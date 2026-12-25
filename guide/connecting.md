# Connecting

Every database has one user, `app`, one Postgres database, `app`, and a password Peat makes. Peat puts what a client needs beside the
`Database` object, in the same namespace:

| Object | Holds |
|---|---|
| Secret `<name>-login` | `username`, `password`, `dbname`, `host`, `serviceHost`, `port` and `url` (a full connection URL), and for [the pooled address](#the-pooled-address) `pooledHost`, `pooledServiceHost` and `pooledUrl` |
| ConfigMap `peat-ca` | `ca.crt`, the certificate authority that signed the database's certificate |

A new database reads `Creating` (its message says its login is being published) until the Secret and ConfigMap are in its namespace, and
`Ready` from then on: `Ready` means a client can read its login. `peat make` waits for exactly that.

Every connection is over TLS and goes through the front door, which reads the database's name from the connection and routes on it.
So a client must connect **by the database's name**, not by an IP address, and should check the certificate with
`sslmode=verify-full`. Both ways a client starts TLS work: the usual one (an SSLRequest first), and Postgres 17's direct TLS
(`sslnegotiation=direct`, which sends the TLS handshake first and saves a round trip). A direct client must offer the ALPN
protocol `postgresql`, as libpq does and as Postgres itself requires; one that does not is refused with the TLS alert
`no_application_protocol`.

## From a pod in the cluster

The name inside the cluster is `<name>.peat-db.svc`, port 5432. Give the pod the Secret and the authority:

```yaml
env:
  - name: DATABASE_URL
    valueFrom: { secretKeyRef: { name: orders-login, key: url } }
  - name: PGSSLROOTCERT
    value: /peat/ca.crt
volumeMounts:
  - { name: peat-ca, mountPath: /peat }
# and under the pod's volumes:
#  - name: peat-ca
#    configMap: { name: peat-ca }
```

`PGSSLROOTCERT` is read by libpq and the clients built on it. Other drivers have a setting of their own for the root certificate.

## From your own machine, without a domain

A port-forward to the front door works for a look around. The connection still names the database (`host=`) while going to your own
machine (`hostaddr=`):

```sh
kubectl -n peat-gateway port-forward svc/pg-front 15432:5432 &
kubectl get configmap peat-ca -o jsonpath='{.data.ca\.crt}' > peat-ca.crt
host=$(kubectl get database orders -o jsonpath='{.status.host}')
PGPASSWORD=$(kubectl get secret orders-login -o jsonpath='{.data.password}' | base64 -d) \
  psql "host=$host hostaddr=127.0.0.1 port=15432 user=app dbname=app sslmode=verify-full sslrootcert=peat-ca.crt"
```

`kubectl` ends a port-forward when its stream drops; start it again if a connection is refused.

## From outside the cluster

Set a domain and a way in on the Platform:

```yaml
spec:
  gateways:
    domain: db.example.com
    service:
      type: LoadBalancer     # or NodePort
    allowFrom:               # optional: who may reach the front door
      - 203.0.113.0/24
```

Then point a wildcard DNS name, `*.db.example.com`, at the front door's address (`kubectl -n peat-gateway get svc pg-front`). Each
database is `<name>.db.example.com` on port 5432:

```sh
peat ca > peat-ca.crt
psql "$(peat url orders)&sslrootcert=peat-ca.crt"
```

`peat url` prints the URL **with the password in it**. Use it at a terminal you are alone at, not in a log or on a shared screen.

`allowFrom` only sees a client's own address where the way in keeps it (a Service with `externalTrafficPolicy: Local`, or a load
balancer that does). Through one that does not, every client appears to come from a machine of the cluster.

## Setting a password

Set a password as a SCRAM verifier, so that the password itself never reaches the server. psql's `\password <role>` does that by
itself: it hashes what you type before it sends it. A password written into `CREATE ROLE` or `ALTER ROLE` as plain text is part of
that statement, and Postgres can write a statement into its log, as it always has: for example when it fails, waits for a lock,
or its server process is killed afterwards.

## The pooled address

Beside its own name every database has a second one, `<name>-pooled` (`orders-pooled.peat-db.svc` inside the cluster, `orders-pooled.db.example.com` from outside), at the same front door, the same port,
the same user and password. The `pooledUrl` in the login Secret is the URL of it, and `peat url <name> --pooled` prints it. Use the same `peat-ca` authority and `sslmode=verify-full`.

A connection to it ends its encryption at the front door and goes through a PgBouncer in transaction mode, shared by every database (one in each gateway pod). That has two effects:

- **Thousands of clients share a database's connections.** The pooler keeps at most `gateways.pooler.poolSize` (20) connections open to one database and lends one to a client for the length of a transaction.
  A gateway takes up to `gateways.pooler.maxClients` (10,000) client connections.
- **A warm rollover does not cut a pooled client.** From the moment the switch is chosen, the pooler holds the database's new transactions, lets the running ones finish (one still running 5 s later is ended, and its client
  sees a closed connection), and lets them go on against the new compute once it serves. A pooled client waits one to two seconds and sees no error; a client of the direct name has its connection cut.

What it costs: **no state survives between transactions.** Session settings (`SET` outside a transaction), temporary tables, session-level advisory locks, `LISTEN`/`NOTIFY`, `WITH HOLD` cursors and anything else kept
by a connection are not safe on it, as with any PgBouncer in transaction mode. Prepared statements made with the protocol (what most drivers use) are kept. It reaches the database `app`, as every login does; use
the direct name for a tool that needs the rest (a migration tool that takes a lock for its whole run, `pg_dump`, logical replication). The pooled address is offered when `gateways.pooler.enabled` is not `false` and, on a platform whose certificates come from an issuer
(`certificates.issuer`), `keys.caSecret` gives the issuer's certificate; each pooled name's certificate is then asked of the same issuer, as a database's own is. A [replica](replicas.md) has no pooled address, and a database with `spec.pooled: false` has none (see [upgrading](upgrading.md) for what the pooled address writes into a database, and what a platform with it off or a database kept out of it does not).

**What it costs the gateway.** A direct connection is only passed through; for a pooled one the gateway also ends the client's encryption and takes each message to the pooler and back. In the lab a pooled
statement took the gateway's one thread about two to two and a half times as long as a direct one, so where that thread is the limit the pooled address does about two-fifths to a half the statements a second.
A new pooled login took it 0.5 to 1 ms, on a shared arm64 machine; amd64 was not measured. That is about a thousand such logins a second for one gateway in the lab, over all its databases together.

A database cannot be made with a name that ends in `-pooled` (that is the pooled address of the database before it) or is `pgbouncer` (the pooler's console). A database made before that rule keeps its name and its
direct address; it has no pooled address, and a database whose pooled name it has as its own name has none either.

A pooled database still sleeps and wakes: the pooler closes a connection it has not used for a minute, so a database whose clients are quiet has no session at the front door and sleeps at its idle time;
the next query of a pooled client wakes it, as a connection to the direct name does (the first query waits while the compute starts). A pooled client counts for a database's sleep only through the connections the
pooler itself holds open to it (an idle pooled client holds none), not as a session of its own.

**How a pooled login works, and what a gateway that is taken over would gain.** The pooler does not hold the databases' passwords. When a client logs in, it asks the database for the stored SCRAM verifier of that user
(a function the control layer makes in each database, `peat_pool.lookup`, and a user of the pooler's own in that database, `peat_pool_<database>`, whose password is that database's alone and is sent to the database only as
a verifier), checks the client against it, and logs in to the database as the client with the proof the client sent. A user whose password is past its `valid until`, or who has none, is given a verifier that nothing matches, and so is refused at the pooled name as at the direct one. Nothing is written to a database for a client that has not logged in. A gateway
that an attacker took over would hold, while its pooler runs: the keys the logins of its pooled clients proved (which log in to those clients' databases as them, until the client's password is changed), the pooler's
password for every database (see below), the key of the control layer's pause calls, and the certificates for the pooled names (which make a pooled name look genuine to a client that does not check it). The gateway
already passes every direct connection through, and holds no database's password, no authority key and no storage credential. Use `sslmode=verify-full` with the platform's authority on both addresses, so that a
certificate for a name that is not the one asked for is refused.

A pooled client has 15 seconds from connecting to finish its TLS handshake and send its startup message; a client that has not by then is cut (this keeps connections that start and stop from filling the gateway's `maxClients`). A client on a slow or lossy network can be given longer with `gateways.pooler.handshakeSeconds`.

A gateway may ask the control layer to ready any database for pooling (`POST /pooling/<database>`, which the front door makes for a client of a pooled name before the client has logged in). That wakes the database and returns its pooler password, whether or not the gateway has a client for it. With that password a holder logs in directly to the database as `peat_pool_<database>` and reads the stored verifier of every role in it (the lookup function is the one thing that user may run, and it returns any role's verifier). So a taken-over gateway reaches the pooler password of every database, not only of those it serves. The control layer cannot tell which databases a gateway has a client for, so it cannot limit the call to them; a password for each database, never shared between databases, is what keeps one database's password from opening another. The verifiers it reads do not hand over a password, but a short or common password can be guessed from one, so give logins long passwords.

## The first connection after a sleep

A database nobody has used for a while is asleep, and a connection wakes it. That first connection waits while the compute starts,
usually a few seconds, so give clients a connect timeout of a minute and let them retry once. [Sleep and wake](sleep-and-wake.md)
says more. pgjdbc gives up after about 10 seconds (`SSL error: Read timed out`) unless `connectTimeout=60` is set.

## Your own certificates

By default Peat signs with an authority of its own, the one in `peat-ca`. To use cert-manager instead, name an issuer in the
Platform's `certificates.issuer`; clients then trust whatever authority that issuer chains to.
