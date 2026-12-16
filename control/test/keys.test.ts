import { describe, expect, test } from 'bun:test'
import { X509Certificate, createPrivateKey, createPublicKey, generateKeyPairSync } from 'node:crypto'
import { connect, createServer } from 'node:tls'
import { AUTH_PRIVATE, AUTH_PUBLIC, CA_CERT, CA_KEY, ENTRIES, TOKENS, issuerCaFindings, keyProblems, makeMissing, mintToken, newCa, newLeaf, plan, suppliedCaProblems, verifiedScope } from '../src/operator/keys'

describe('the keys an install gives none of', () => {
  test('made whole from nothing: the pair, seven tokens each of its scope, the authority; and nothing is left to make', () => {
    const made = makeMissing({})
    expect(Object.keys(made).sort()).toEqual([...ENTRIES].sort())
    expect(keyProblems(made)).toEqual([])
    for (const t of TOKENS) expect(verifiedScope(made[t.key]!, made[AUTH_PUBLIC]!)).toBe(t.scope)
    expect(makeMissing(made)).toEqual({})
  })
  test('a given private key is kept: its public half is derived and the tokens are signed by it', () => {
    const given = makeMissing({})
    const made = makeMissing({ [AUTH_PRIVATE]: given[AUTH_PRIVATE]! })
    expect(made[AUTH_PRIVATE]).toBeUndefined()
    expect(made[AUTH_PUBLIC]!.trim()).toBe(createPublicKey(createPrivateKey(given[AUTH_PRIVATE]!)).export({ format: 'pem', type: 'spki' }).toString().trim())
    expect(verifiedScope(made[TOKENS[0].key]!, given[AUTH_PUBLIC]!)).toBe(TOKENS[0].scope)
  })
  test('a half-made state is refused, never completed by replacing the kept half', () => {
    expect(() => plan(new Set([AUTH_PUBLIC]))).toThrow('without auth_private_key.pem')
    expect(() => plan(new Set([TOKENS[0].key]))).toThrow('without auth_private_key.pem')
    expect(() => plan(new Set([AUTH_PRIVATE, CA_CERT]))).toThrow('ca.crt is kept without ca.key')
  })
  test('a token signed by another key, or of another scope, is a problem', () => {
    const a = makeMissing({}), b = makeMissing({})
    expect(keyProblems({ ...a, [TOKENS[0].key]: b[TOKENS[0].key]! })).toEqual([`${TOKENS[0].key}: not signed by the kept key with scope ${TOKENS[0].scope}`])
    expect(keyProblems({ ...a, [TOKENS[0].key]: mintToken(a[AUTH_PRIVATE]!, 'admin') })).toHaveLength(1)
    expect(keyProblems({ ...a, [CA_KEY]: b[CA_KEY]! })).toEqual([`${CA_KEY}: is not the key of ${CA_CERT}`])
  })
})

describe('certificates', () => {
  test('the authority is a self-signed CA valid ten years', () => {
    const ca = newCa(new Date('2026-12-01T00:00:00Z'))
    const c = new X509Certificate(ca.certPem)
    expect(c.ca).toBe(true)
    expect(c.verify(c.publicKey)).toBe(true)
    expect(c.subject).toBe('CN=Peat platform CA')
    expect(new Date(c.validTo).getUTCFullYear()).toBe(2036)
  })
  test('a database certificate is signed by the authority, names the database and is for a server', () => {
    const ca = newCa()
    const leaf = newLeaf(ca, ['orders.peat-db.svc', 'orders.peat-db.svc.cluster.local', 'orders.db.example.com'])
    const c = new X509Certificate(leaf.certPem)
    expect(c.ca).toBe(false)
    expect(c.verify(new X509Certificate(ca.certPem).publicKey)).toBe(true)
    expect(c.checkHost('orders.db.example.com')).toBe('orders.db.example.com')
    expect(c.checkHost('orders.peat-db.svc')).toBe('orders.peat-db.svc')
    expect(c.checkHost('other.db.example.com')).toBeUndefined()
    expect(c.keyUsage).toContain('1.3.6.1.5.5.7.3.1')
    expect(c.checkPrivateKey(createPrivateKey(leaf.keyPem))).toBe(true)
  })
  test('a TLS client that trusts only the authority and checks the name accepts the database certificate (verify-full)', async () => {
    const ca = newCa()
    const leaf = newLeaf(ca, ['orders.db.example.com'])
    const server = createServer({ cert: leaf.certPem, key: leaf.keyPem }, (s) => s.end('ok'))
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', () => r()))
    const port = (server.address() as { port: number }).port
    const talk = (servername: string) => new Promise<string>((resolve, reject) => {
      const s = connect({ host: '127.0.0.1', port, servername, ca: ca.certPem, rejectUnauthorized: true }, () => {})
      let got = ''
      s.on('data', (d) => { got += d })
      s.on('end', () => resolve(got))
      s.on('error', reject)
    })
    expect(await talk('orders.db.example.com')).toBe('ok')
    await expect(talk('other.db.example.com')).rejects.toThrow()
    server.close()
  })
})

// A client verifies a database's certificate against the authority's certificate alone (sslmode=verify-full): the leaf must say who issued it as the
// authority's own certificate writes itself, carry its key identifier and be signed as its key signs. A fixed name and a P-256 signature only worked for
// the authority this operator makes.
describe('a database certificate under an authority a person gave', () => {
  const shapes = {
    'a name of its own': { commonName: 'Example Corp Root' },
    'a name with an organization': { commonName: 'Example Corp Root', organization: 'Example Corp' },
    'the name the operator gives its own, with RSA': { key: 'rsa' as const },
    'a name of its own, with RSA': { commonName: 'Example RSA CA', key: 'rsa' as const },
    'P-384': { commonName: 'Example P-384 CA', key: 'p384' as const },
    'P-521': { commonName: 'Example P-521 CA', key: 'p521' as const },
  }
  const talk = (ca: { certPem: string }, leaf: { certPem: string; keyPem: string }, servername: string) => new Promise<string>((resolve, reject) => {
    const server = createServer({ cert: leaf.certPem, key: leaf.keyPem }, (s) => s.end('ok'))
    server.listen(0, '127.0.0.1', () => {
      const s = connect({ host: '127.0.0.1', port: (server.address() as { port: number }).port, servername, ca: ca.certPem, rejectUnauthorized: true }, () => {})
      let got = ''
      s.on('data', (d) => { got += d })
      s.on('end', () => { server.close(); resolve(got) })
      s.on('error', (e) => { server.close(); reject(e) })
    })
  })
  for (const [what, shape] of Object.entries(shapes)) {
    test(`${what}: the certificate is issued by its subject, names its key, and a verify-full client accepts it`, async () => {
      const ca = newCa(new Date(), 3650, shape)
      const authority = new X509Certificate(ca.certPem)
      expect(suppliedCaProblems({ cert: ca.certPem, key: ca.keyPem })).toEqual([])
      const leaf = newLeaf(ca, ['orders.peat-db.svc'])
      const c = new X509Certificate(leaf.certPem)
      expect(c.issuer).toBe(authority.subject)
      expect(c.checkIssued(authority)).toBeTruthy()
      expect(c.verify(authority.publicKey)).toBe(true)
      expect(await talk(ca, leaf, 'orders.peat-db.svc')).toBe('ok')
    })
  }
  test('the operator\'s own authority gives the certificate it always did: issued by CN=Peat platform CA, ECDSA with SHA-256, the authority\'s own key identifier', () => {
    const ca = newCa()
    const c = new X509Certificate(newLeaf(ca, ['orders.peat-db.svc']).certPem)
    expect(c.issuer).toBe('CN=Peat platform CA')
    expect(c.checkIssued(new X509Certificate(ca.certPem))).toBeTruthy()
    const hex = (x: X509Certificate) => x.raw.toString('hex')
    // the authority's subject key identifier is the leaf's authority key identifier, byte for byte
    const keyId = /0603551d0e04160414([0-9a-f]{40})/.exec(hex(new X509Certificate(ca.certPem)))![1]
    expect(hex(c)).toContain(`0603551d23041830168014${keyId}`)
    expect(hex(c)).toContain('06082a8648ce3d040302') // ecdsa-with-SHA256, the signature algorithm the leaf has always had
  })
  test('a key that cannot sign here is refused before it signs anything, and says so', () => {
    const { privateKey } = generateKeyPairSync('ed25519')
    const key = privateKey.export({ format: 'pem', type: 'pkcs8' }) as string
    const ca = newCa()
    expect(() => newLeaf({ certPem: ca.certPem, keyPem: key }, ['orders.peat-db.svc'])).toThrow('ed25519')
    expect(suppliedCaProblems({ cert: ca.certPem, key })[0]).toContain('keys.caSecret: tls.key is a key of the kind ed25519')
  })
})

describe('an authority a person gave, checked before anything is signed', () => {
  const now = new Date('2027-01-01T00:00:00Z')
  const ca = newCa(new Date('2026-12-01T00:00:00Z'))
  const given = (cert: string, key: string) => suppliedCaProblems({ cert, key }, now)
  test('a good one has no problem, whatever its name', () => {
    expect(given(ca.certPem, ca.keyPem)).toEqual([])
    const other = newCa(new Date('2026-12-01T00:00:00Z'), 3650, { commonName: 'Example Corp Root', organization: 'Example Corp', key: 'p384' })
    expect(given(other.certPem, other.keyPem)).toEqual([])
  })
  test('refused, naming keys.caSecret: not a certificate, not a key, a key that is not its key, not an authority, not valid yet, expired', () => {
    expect(given('junk', ca.keyPem)).toEqual(['keys.caSecret: tls.crt is not a certificate'])
    expect(given(ca.certPem, 'junk')).toEqual(['keys.caSecret: tls.key is not a private key'])
    const other = newCa(new Date('2026-12-01T00:00:00Z'))
    expect(given(ca.certPem, other.keyPem)).toEqual(['keys.caSecret: tls.key is not the key of tls.crt'])
    const leaf = newLeaf(ca, ['orders.peat-db.svc'], new Date('2026-12-01T00:00:00Z'))
    expect(given(leaf.certPem, leaf.keyPem)).toEqual(['keys.caSecret: tls.crt is not a certificate authority (basicConstraints CA is not set)'])
    expect(suppliedCaProblems({ cert: ca.certPem, key: ca.keyPem }, new Date('2026-01-01T00:00:00Z'))[0]).toContain('tls.crt is not valid until')
    expect(suppliedCaProblems({ cert: ca.certPem, key: ca.keyPem }, new Date(new X509Certificate(ca.certPem).validToDate.getTime() + 1000))).toEqual(['keys.caSecret: tls.crt has expired'])
  })
})

describe('an authority a person gave: its strength, and what clients hold above it', () => {
  const now = new Date()
  const root = newCa(now, 3650, { commonName: 'Example Root', organization: 'Example' })
  const inter = newCa(now, 1000, { commonName: 'Example Issuing CA', organization: 'Example', under: root })
  const problems = (cert: string, key: string) => suppliedCaProblems({ cert, key }, now)
  test('an RSA key under 2048 bits is refused (OpenSSL clients at security level 2 would refuse what it signs); 2048 is taken', () => {
    const small = newCa(now, 3650, { key: 'rsa', rsaBits: 1024 })
    expect(problems(small.certPem, small.keyPem)).toEqual(["keys.caSecret: tls.key is an RSA key of 1024 bits: OpenSSL clients at their default security level refuse certificates signed under less than 2048"])
    const fine = newCa(now, 3650, { key: 'rsa' })
    expect(problems(fine.certPem, fine.keyPem)).toEqual([])
  })
  test('an intermediate with nothing above it in the file is refused, saying what to put there', () => {
    const [refused] = problems(inter.certPem, inter.keyPem)
    expect(refused).toContain('keys.caSecret: tls.crt is an intermediate authority (issued by O=Example, CN=Example Root) and holds nothing above it')
    expect(refused).toContain('put the chain in tls.crt, this certificate first')
    // a certificate that is not its issuer's is no help
    const other = newCa(now, 3650, { commonName: 'Another Root' })
    expect(problems(inter.certPem + other.certPem, inter.keyPem)).toHaveLength(1)
  })
  test('the chain in the file, this certificate first: taken; and a client given exactly that file verifies a database certificate against it', async () => {
    const bundle = inter.certPem + root.certPem
    expect(problems(bundle, inter.keyPem)).toEqual([])
    const third = newCa(now, 500, { commonName: 'Example Third', under: inter })
    expect(problems(third.certPem + inter.certPem + root.certPem, third.keyPem)).toEqual([])
    expect(problems(third.certPem + inter.certPem, third.keyPem)).toHaveLength(1)
    const leaf = newLeaf({ certPem: bundle, keyPem: inter.keyPem }, ['orders.peat-db.svc'])
    expect(new X509Certificate(leaf.certPem).issuer).toBe(new X509Certificate(inter.certPem).subject)
    const server = createServer({ cert: leaf.certPem, key: leaf.keyPem }, (c) => c.end('ok'))
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', () => r()))
    const talk = (ca: string) => new Promise<string>((resolve, reject) => {
      const c = connect({ host: '127.0.0.1', port: (server.address() as { port: number }).port, servername: 'orders.peat-db.svc', ca, rejectUnauthorized: true }, () => {})
      let got = ''
      c.on('data', (d) => { got += d }); c.on('end', () => resolve(got)); c.on('error', reject)
    })
    expect(await talk(bundle)).toBe('ok')
    await expect(talk(inter.certPem)).rejects.toThrow() // the intermediate alone is what is refused above
    server.close()
  })
})

describe('an issuer\'s certificate, given with certificates.issuer', () => {
  const ca = newCa(new Date('2026-12-01T00:00:00Z'))
  const until = new X509Certificate(ca.certPem).validToDate
  test('the certificate alone: ca.crt first (the authority above an intermediate issuer), else tls.crt', () => {
    const leaf = newLeaf(ca, ['issuer.example.com'], new Date('2026-12-01T00:00:00Z'))
    expect(issuerCaFindings({ 'ca.crt': ca.certPem, 'tls.crt': leaf.certPem }, new Date('2027-01-01T00:00:00Z'))).toEqual({ cert: ca.certPem, problems: [], warnings: [] })
    expect(issuerCaFindings({ 'tls.crt': ca.certPem }, new Date('2027-01-01T00:00:00Z')).cert).toBe(ca.certPem)
  })
  test('refused: its key beside it, no certificate, not a certificate, not an authority, not valid yet, expired', () => {
    const at = new Date('2027-01-01T00:00:00Z')
    expect(issuerCaFindings({ 'ca.crt': ca.certPem, 'tls.key': ca.keyPem }, at).problems).toEqual(["keys.caSecret: holds tls.key; with certificates.issuer give the issuer's certificate alone (ca.crt or tls.crt): the control layer can read the platform namespace's Secrets"])
    expect(issuerCaFindings({}, at).problems).toEqual(['keys.caSecret: holds no ca.crt or tls.crt'])
    expect(issuerCaFindings({ 'ca.crt': 'junk' }, at).problems).toEqual(["keys.caSecret: the issuer's certificate is not a certificate"])
    const leaf = newLeaf(ca, ['issuer.example.com'], new Date('2026-12-01T00:00:00Z'))
    expect(issuerCaFindings({ 'tls.crt': leaf.certPem }, at).problems).toEqual(["keys.caSecret: the issuer's certificate is not an authority"])
    expect(issuerCaFindings({ 'ca.crt': ca.certPem }, new Date('2026-01-01T00:00:00Z')).problems[0]).toContain('is not valid until')
    expect(issuerCaFindings({ 'ca.crt': ca.certPem }, new Date(until.getTime() + 1000)).problems).toEqual(["keys.caSecret: the issuer's certificate has expired"])
  })
  test('a warning in its last 30 days, none before', () => {
    expect(issuerCaFindings({ 'ca.crt': ca.certPem }, new Date(until.getTime() - 10 * 86_400_000)).warnings[0]).toContain(`expires on ${until.toISOString()}`)
    expect(issuerCaFindings({ 'ca.crt': ca.certPem }, new Date(until.getTime() - 31 * 86_400_000)).warnings).toEqual([])
  })
})
