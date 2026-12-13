// Throughput of the gateway and its front door, measured with pgbench against a Postgres on this machine. It starts the same two pieces a gateway pod runs (gateway.ts, front.ts) in
// front of that Postgres and prints the two ports; the measure is `pgbench` through each, and straight to the Postgres, with the same clients.
//
//   1. a Postgres with TLS on (ssl = on and a self-signed certificate; the front door only takes TLS), a database `bench` filled by `pgbench -i`;
//   2. PGPORT=<its port> bun bench/gateway-throughput.ts      (GWPORT and FRONTPORT default to 56001 and 56002)
//   3. through the front door, as a client does (TLS, the database named by the server name; hostaddr sends it to this machine):
//        pgbench -n -S -M prepared -c 16 -j 4 -T 10 "host=bench.example.com hostaddr=127.0.0.1 port=56002 sslmode=require dbname=bench user=bench"
//      through a database's own route (no TLS, one hop), and direct:
//        pgbench ... "host=127.0.0.1 port=56001 sslmode=disable dbname=bench user=bench"
//        pgbench ... "host=bench.example.com hostaddr=127.0.0.1 port=<PGPORT> sslmode=require dbname=bench user=bench"
//   -M simple and -M prepared both; -S is the read-only script, the default is the mixed one.
//
// Not a test (bun test reads *.test.ts only) and it opens nothing outside this machine.
import { createGateway, type Api, type Names } from '../src/gateway/gateway'
import { startFront } from '../src/gateway/front'

const PG = Number(process.env['PGPORT'] ?? 55432)
const GW = Number(process.env['GWPORT'] ?? 56001)
const FRONT = Number(process.env['FRONTPORT'] ?? 56002)
const names: Names = {
  namespace: 'bench', routeAnnotation: 'route', sleepEnabledAnnotation: 'sleep', sleepIdleMinutesAnnotation: 'idle', sleepFullMinutesAnnotation: 'full', sleepNever: 'never',
  hibernationAnnotation: 'hibernation', fencedInstancesAnnotation: 'fenced', fenceAll: '["*"]', idleSinceAnnotation: 'idle-since', suspendedByAnnotation: 'suspended-by',
  portRanges: [{ from: 1024, to: 65535 }], permanentPorts: { from: 15000, to: 15999 },
}
// an awake database: the only call that matters is the list of Services, which names the one route
const api: Api = {
  listServices: async () => [{ metadata: { name: 'bench', annotations: { route: 'bench/bench' } }, spec: { ports: [{ port: 5432, targetPort: GW }] } }],
  getCluster: async () => ({ metadata: { annotations: {} } }), getPod: async () => null, listClusters: async () => [], listBackups: async () => [],
  listSchedules: async () => [], suspendSchedule: async () => {}, resumeSchedule: async () => {}, wake: async () => {}, fence: async () => {}, hibernate: async () => {}, unfence: async () => {},
}
const gateway = createGateway({ api, names, target: () => ({ host: '127.0.0.1', port: PG }), listenHost: '127.0.0.1', log: () => {} })
gateway.start()
await gateway.refresh()
startFront({ port: FRONT, routePort: async () => GW, handoff: (port, client, hello) => gateway.adopt(port, client, hello), log: () => {} })
console.log(`gateway route on ${GW}, front door on ${FRONT}, database on ${PG}`)
setInterval(() => {}, 1 << 30)
