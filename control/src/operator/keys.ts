// The platform's keys, made once when the install gives none, and kept: the Ed25519 pair Neon's tokens are signed with, the tokens each
// storage piece carries, and a certificate authority of the platform's own that signs each database's server certificate.
//
//   - The pair: the public half goes to every piece that verifies a token; the private half to the control layer alone, which signs the
//     tokens it hands the computes (scope `tenant`, one tenant each) and calls the storage with. Neon's tokens carry no expiry and no
//     rotation (its own documentation); none is added here.
//   - Seven tokens, one per holder and scope (TOKENS). Stored rather than minted at every reconcile, so a pod reads the same bytes after a
//     restart of the operator.
//   - The authority: valid ten years (nothing renews an authority, and a replaced one means every client must trust the new certificate).
//     Its certificate is public (published in every namespace that holds a Database); its key is not.
//
// Nothing here ever replaces a stored value: `plan` fills what is missing and refuses a half-made state it cannot complete (a token with no
// private key, a certificate without its key), because overwriting one half would orphan everything signed or trusted by the other.
// Certificates are written as DER by hand: Node can parse a certificate but cannot make one, and an external tool would put a private key
// in a file or a process's arguments.
import { X509Certificate, createHash, createPrivateKey, createPublicKey, generateKeyPairSync, randomBytes, sign, verify, type KeyObject } from 'node:crypto'

export const AUTH_PRIVATE = 'auth_private_key.pem'
export const AUTH_PUBLIC = 'auth_public_key.pem'
export const CA_CERT = 'ca.crt'
export const CA_KEY = 'ca.key'
export const CA_COMMON_NAME = 'Peat platform CA'
export const CA_DAYS = 3650

/** Neon's token scopes, and which holder carries which. `key` is the entry in the operator's record and in the holder's Secret. */
export const TOKENS = [
  { key: 'storcon_to_pageservers.jwt', scope: 'pageserverapi', holder: 'controller', use: 'the storage controller to every pageserver' },
  { key: 'storcon_to_safekeepers.jwt', scope: 'safekeeperdata', holder: 'controller', use: 'the storage controller to every safekeeper' },
  { key: 'storcon_to_control_plane.jwt', scope: 'generations_api', holder: 'controller', use: "the storage controller's calls to the control layer's hook" },
  { key: 'storcon_peer.jwt', scope: 'admin', holder: 'controller', use: 'a controller to another controller (its handover)' },
  { key: 'pageserver_to_controller.jwt', scope: 'generations_api', holder: 'pageserver', use: "a pageserver's upcalls (re-attach, validate)" },
  { key: 'pageserver_to_safekeepers.jwt', scope: 'safekeeperdata', holder: 'pageserver', use: "a pageserver's log streams from the safekeepers" },
  { key: 'safekeeper_peer.jwt', scope: 'safekeeperdata', holder: 'safekeeper', use: 'a safekeeper to another (pull_timeline)' },
] as const
export type Holder = (typeof TOKENS)[number]['holder']

/** Every entry of the operator's record of the keys, in the order it writes them. */
export const ENTRIES = [AUTH_PRIVATE, AUTH_PUBLIC, ...TOKENS.map((t) => t.key), CA_CERT, CA_KEY] as const

const b64u = (b: Buffer | string) => Buffer.from(b).toString('base64url')

export function newAuthPair(): { privatePem: string; publicPem: string } {
  const { publicKey, privateKey } = generateKeyPairSync('ed25519')
  return { privatePem: privateKey.export({ format: 'pem', type: 'pkcs8' }) as string, publicPem: publicKey.export({ format: 'pem', type: 'spki' }) as string }
}

export const publicOf = (privatePem: string): string => createPublicKey(createPrivateKey(privatePem)).export({ format: 'pem', type: 'spki' }) as string

/** A token as Neon reads it: an EdDSA JWT whose claims are the scope (and, for a tenant's token, its tenant), with no expiry. */
export function mintToken(privatePem: string, scope: string, more: Record<string, unknown> = {}): string {
  const head = b64u(JSON.stringify({ alg: 'EdDSA', typ: 'JWT' }))
  const body = b64u(JSON.stringify({ scope, ...more }))
  return `${head}.${body}.${b64u(sign(null, Buffer.from(`${head}.${body}`), createPrivateKey(privatePem)))}`
}

/** The scope of a token whose signature `publicPem` verifies, or null when the token is malformed or signed by another key. */
export function verifiedScope(token: string, publicPem: string): string | null {
  const parts = token.split('.')
  if (parts.length !== 3) return null
  try {
    const head = JSON.parse(Buffer.from(parts[0]!, 'base64url').toString())
    if (head.alg !== 'EdDSA') return null
    const good = verify(null, Buffer.from(`${parts[0]}.${parts[1]}`), createPublicKey(publicPem), Buffer.from(parts[2]!, 'base64url'))
    const claims = JSON.parse(Buffer.from(parts[1]!, 'base64url').toString())
    return good && typeof claims.scope === 'string' ? claims.scope : null
  } catch {
    return null
  }
}

// ---- certificates (RFC 5280), as DER

const der = (tag: number, ...content: Buffer[]): Buffer => {
  const body = Buffer.concat(content)
  const n = body.length
  const len = n < 0x80 ? Buffer.from([n]) : n < 0x100 ? Buffer.from([0x81, n]) : Buffer.from([0x82, n >> 8, n & 0xff])
  return Buffer.concat([Buffer.from([tag]), len, body])
}
const seq = (...c: Buffer[]) => der(0x30, ...c)
const oid = (dotted: string) => {
  const [a, b, ...rest] = dotted.split('.').map(Number) as [number, number, ...number[]]
  const bytes = [a * 40 + b]
  for (const part of rest) {
    const groups = [part & 0x7f]
    for (let v = part >> 7; v > 0; v >>= 7) groups.unshift((v & 0x7f) | 0x80)
    bytes.push(...groups)
  }
  return der(0x06, Buffer.from(bytes))
}
/** UTCTime before 2050, GeneralizedTime from then (RFC 5280, 4.1.2.5). */
const time = (d: Date) => {
  const p = (n: number) => String(n).padStart(2, '0')
  const year = d.getUTCFullYear()
  const rest = `${p(d.getUTCMonth() + 1)}${p(d.getUTCDate())}${p(d.getUTCHours())}${p(d.getUTCMinutes())}${p(d.getUTCSeconds())}Z`
  return year < 2050 ? der(0x17, Buffer.from(`${p(year % 100)}${rest}`)) : der(0x18, Buffer.from(`${year}${rest}`))
}
const name = (commonName: string, organization?: string) => seq(
  ...(organization ? [der(0x31, seq(oid('2.5.4.10'), der(0x0c, Buffer.from(organization))))] : []),
  der(0x31, seq(oid('2.5.4.3'), der(0x0c, Buffer.from(commonName)))),
)
const extension = (id: string, critical: boolean, value: Buffer) => seq(oid(id), ...(critical ? [der(0x01, Buffer.from([0xff]))] : []), der(0x04, value))
const serialNumber = () => {
  const s = randomBytes(16)
  s[0] = (s[0]! & 0x7f) | 0x01 // positive, and never a leading zero byte that DER would have to drop
  return s
}
const keyIdOf = (spki: Buffer) => createHash('sha1').update(tlvs(tlvs(spki)[0]!.body)[1]!.body.subarray(1)).digest() // RFC 5280, 4.2.1.2, method 1: the key's bit string, less its unused-bits byte
const pem = (kind: string, b: Buffer) => `-----BEGIN ${kind}-----\n${b.toString('base64').match(/.{1,64}/g)!.join('\n')}\n-----END ${kind}-----\n`

// ---- what a key signs with, and a certificate read back (just far enough to issue under it)

/** The kinds of authority key that can sign a database's certificate: what a signature of each needs, by the key's own type. */
/** The smallest RSA authority key OpenSSL clients take at their default security level (2). */
export const MIN_RSA_BITS = 2048
export const SIGNING_KEYS = 'ECDSA (P-256, P-384 or P-521) and RSA'
type Signer = { algorithm: Buffer; signature: (tbs: Buffer) => Buffer }
/** How a certificate is signed by `key` (RFC 5758, RFC 4055), or null for a kind of key this does not sign with (Ed25519, RSA-PSS, DSA...). */
function signerOf(key: KeyObject): Signer | null {
  if (key.asymmetricKeyType === 'rsa') return { algorithm: seq(oid('1.2.840.113549.1.1.11'), der(0x05, Buffer.alloc(0))), signature: (tbs) => sign('sha256', tbs, key) }
  if (key.asymmetricKeyType !== 'ec') return null
  const hashed = { prime256v1: ['sha256', '1.2.840.10045.4.3.2'], secp384r1: ['sha384', '1.2.840.10045.4.3.3'], secp521r1: ['sha512', '1.2.840.10045.4.3.4'] }[String(key.asymmetricKeyDetails?.namedCurve)]
  return hashed ? { algorithm: seq(oid(hashed[1]!)), signature: (tbs) => sign(hashed[0]!, tbs, { key, dsaEncoding: 'der' }) } : null
}
const signTbs = (tbs: Buffer, signer: Signer) => seq(tbs, signer.algorithm, der(0x03, Buffer.concat([Buffer.from([0x00]), signer.signature(tbs)])))

interface Tlv { tag: number; raw: Buffer; body: Buffer }
/** The elements of a DER value that holds a sequence of them; throws on a length that runs past the value. */
function tlvs(b: Buffer): Tlv[] {
  const out: Tlv[] = []
  for (let i = 0; i < b.length;) {
    let at = i + 2, len = b[i + 1]!
    if (len & 0x80) {
      const n = len & 0x7f
      if (n === 0 || n > 4 || at + n > b.length) throw new Error('not DER')
      len = 0
      for (let j = 0; j < n; j++) len = len * 256 + b[at++]!
    }
    if (at + len > b.length) throw new Error('not DER')
    out.push({ tag: b[i]!, raw: b.subarray(i, at + len), body: b.subarray(at, at + len) })
    i = at + len
  }
  return out
}
/** What issuing under an authority needs of its certificate, as its own bytes give it: its subject exactly as written, and its key identifier. */
interface CaFields { subject: Buffer; keyId: Buffer; keyUsage?: Buffer }
function caFieldsOf(cert: X509Certificate): CaFields {
  const fields = tlvs(tlvs(tlvs(cert.raw)[0]!.body)[0]!.body)
  const at = fields[0]!.tag === 0xa0 ? 1 : 0 // the version, when written
  const subject = fields[at + 4]!.raw
  const spki = fields[at + 5]!
  const extensions = fields.find((f) => f.tag === 0xa3)
  const find = (wanted: Buffer) => {
    for (const e of extensions ? tlvs(tlvs(extensions.body)[0]!.body) : []) {
      const [which, ...rest] = tlvs(e.body)
      if (which!.raw.equals(wanted)) return tlvs(rest[rest.length - 1]!.body)[0]!
    }
    return undefined
  }
  // its own key identifier when it has one (a client matches the leaf's authority key identifier against it); else RFC 5280 4.2.1.2, method 1, over its key's bit string
  const ski = find(oid('2.5.29.14'))
  const bits = tlvs(spki.body)[1]!.body
  return { subject, keyId: ski ? ski.body : createHash('sha1').update(bits.subarray(1)).digest(), keyUsage: find(oid('2.5.29.15'))?.body }
}

/**
 * Whether a certificate names this authority as its issuer: its issuer name is the authority's subject, byte for byte, and its authority key
 * identifier (when it has one) is the authority's key id. A certificate that does not was made by an older operator, which signed every
 * certificate in the one name of its own authority whatever authority was given: a client cannot build a chain from it to the one it holds.
 */
export function issuedUnder(certPem: string, ca: string): boolean {
  const cert = new X509Certificate(certPem)
  const tbs = tlvs(tlvs(tlvs(cert.raw)[0]!.body)[0]!.body)
  const fields = tbs[0]!.tag === 0xa0 ? tbs.slice(1) : tbs
  const issuer = fields[2]!.raw
  const authority = caFieldsOf(new X509Certificate(ca))
  if (!issuer.equals(authority.subject)) return false
  const extensions = tbs.find((f) => f.tag === 0xa3)
  for (const e of extensions ? tlvs(tlvs(extensions.body)[0]!.body) : []) {
    const [which, ...rest] = tlvs(e.body)
    if (!which!.raw.equals(oid('2.5.29.35'))) continue
    const keyId = tlvs(tlvs(rest[rest.length - 1]!.body)[0]!.body).find((f) => f.tag === 0x80)
    return !keyId || keyId.body.equals(authority.keyId)
  }
  return true
}

/** Whether a keyUsage extension's bit string has keyCertSign (bit 5) set. */
const mayIssue = (keyUsage: Buffer | undefined) => keyUsage === undefined || (keyUsage.length > 1 && (keyUsage[1]! & 0x04) !== 0)

/**
 * What is wrong with an authority a person gave (`keys.caSecret`, its certificate and key), by what it would do to the clients: each says `keys.caSecret`
 * and names a property, never a value. A certificate that is not an authority, not yet valid or expired, a key that is not its key, and a key of a kind
 * this cannot sign with would each give certificates no client accepts while everything else looked well. Empty when it can sign.
 */
export function suppliedCaProblems(given: { cert: string; key: string }, now: Date = new Date()): string[] {
  const out: string[] = []
  let cert: X509Certificate | undefined
  try { cert = new X509Certificate(given.cert) } catch { out.push('keys.caSecret: tls.crt is not a certificate') }
  let key: KeyObject | undefined
  try { key = createPrivateKey(given.key) } catch { out.push('keys.caSecret: tls.key is not a private key') }
  if (cert) {
    if (!cert.ca) out.push('keys.caSecret: tls.crt is not a certificate authority (basicConstraints CA is not set)')
    else try { if (!mayIssue(caFieldsOf(cert).keyUsage)) out.push('keys.caSecret: tls.crt may not sign certificates (its keyUsage lacks keyCertSign)') } catch { out.push('keys.caSecret: tls.crt cannot be read as a certificate') }
    if (cert.validFromDate.getTime() > now.getTime()) out.push(`keys.caSecret: tls.crt is not valid until ${cert.validFromDate.toISOString()}`)
    if (cert.validToDate.getTime() < now.getTime()) out.push('keys.caSecret: tls.crt has expired')
  }
  // an authority that is not self-signed is only as good as what clients hold above it: they verify against exactly what tls.crt holds (the ConfigMap
  // peat-ca), and OpenSSL, as libpq has it, takes no certificate that is not self-signed as the end of a chain
  if (cert && out.length === 0) {
    const held = (given.cert.match(/-----BEGIN CERTIFICATE-----[\s\S]+?-----END CERTIFICATE-----/g) ?? []).flatMap((c) => { try { return [new X509Certificate(c)] } catch { return [] } })
    const selfSigned = (c: X509Certificate) => { try { return c.subject === c.issuer && c.verify(c.publicKey) } catch { return false } }
    let top = cert
    for (let i = 0; i < held.length && !selfSigned(top); i++) {
      const next = held.find((o) => o !== top && top.checkIssued(o) && top.verify(o.publicKey))
      if (!next) break
      top = next
    }
    if (!selfSigned(top)) out.push(`keys.caSecret: tls.crt is an intermediate authority (issued by ${top.issuer.replace(/\n/g, ', ')}) and holds nothing above it: clients verify against exactly what tls.crt holds, and OpenSSL takes no certificate that is not self-signed as a trust anchor; put the chain in tls.crt, this certificate first and each issuer after it up to the root`)
  }
  if (key && key.asymmetricKeyType === 'rsa' && (key.asymmetricKeyDetails?.modulusLength ?? 0) < MIN_RSA_BITS) out.push(`keys.caSecret: tls.key is an RSA key of ${key.asymmetricKeyDetails?.modulusLength ?? 0} bits: OpenSSL clients at their default security level refuse certificates signed under less than ${MIN_RSA_BITS}`)
  if (key && !signerOf(key)) out.push(`keys.caSecret: tls.key is a key of the kind ${key.asymmetricKeyType}${key.asymmetricKeyDetails?.namedCurve ? ` (${key.asymmetricKeyDetails.namedCurve})` : ''}, and ${SIGNING_KEYS} keys are the ones that can sign the databases' certificates`)
  if (cert && key && !cert.checkPrivateKey(key)) out.push('keys.caSecret: tls.key is not the key of tls.crt')
  return out
}

/** A self-signed authority: basicConstraints CA (critical), keyUsage keyCertSign and cRLSign (critical), its key identifier. */
export function newCa(now: Date = new Date(), days: number = CA_DAYS, shape: { commonName?: string; organization?: string; key?: 'p256' | 'p384' | 'p521' | 'rsa'; rsaBits?: number; under?: { certPem: string; keyPem: string } } = {}): { certPem: string; keyPem: string } {
  const curve = ({ p256: 'prime256v1', p384: 'secp384r1', p521: 'secp521r1', rsa: undefined } as const)[shape.key ?? 'p256']
  const { publicKey, privateKey } = curve ? generateKeyPairSync('ec', { namedCurve: curve }) : generateKeyPairSync('rsa', { modulusLength: shape.rsaBits ?? 2048 })
  const spki = publicKey.export({ format: 'der', type: 'spki' })
  const subject = name(shape.commonName ?? CA_COMMON_NAME, shape.organization)
  // an intermediate (`under`: the authority above it) is issued by that authority's subject and signed by its key; otherwise self-signed
  const above = shape.under ? { fields: caFieldsOf(new X509Certificate(shape.under.certPem)), signer: signerOf(createPrivateKey(shape.under.keyPem))! } : undefined
  const signer = above?.signer ?? signerOf(privateKey)!
  const tbs = seq(
    der(0xa0, der(0x02, Buffer.from([0x02]))),
    der(0x02, serialNumber()),
    signer.algorithm,
    above?.fields.subject ?? subject,
    seq(time(now), time(new Date(now.getTime() + days * 86_400_000))),
    subject,
    spki,
    der(0xa3, seq(
      extension('2.5.29.19', true, seq(der(0x01, Buffer.from([0xff])))),
      extension('2.5.29.15', true, der(0x03, Buffer.from([0x01, 0x06]))), // keyCertSign (bit 5) and cRLSign (bit 6)
      extension('2.5.29.14', false, der(0x04, keyIdOf(spki))),
      ...(above ? [extension('2.5.29.35', false, seq(der(0x80, above.fields.keyId)))] : []),
    )),
  )
  return { certPem: pem('CERTIFICATE', signTbs(tbs, signer)), keyPem: privateKey.export({ format: 'pem', type: 'pkcs8' }) as string }
}

/**
 * A database's server certificate, signed by the authority: its names in subjectAltName (the first is also its common name), keyUsage
 * digitalSignature and keyEncipherment, extendedKeyUsage serverAuth, and the authority's key identifier. A key of its own, P-256.
 * Issued under the authority exactly as its certificate writes itself (its subject as the issuer, its own key identifier), and signed as its key
 * signs (ECDSA P-256, P-384, P-521 or RSA): an authority a person gave need not be the one this makes. `suppliedCaProblems` is the check before.
 */
export function newLeaf(ca: { certPem: string; keyPem: string }, dnsNames: string[], now: Date = new Date(), days = 365): { certPem: string; keyPem: string } {
  if (dnsNames.length === 0) throw new Error('a certificate needs at least one name')
  const caKey = createPrivateKey(ca.keyPem)
  const signer = signerOf(caKey)
  if (!signer) throw new Error(`the authority's key is of the kind ${caKey.asymmetricKeyType}: only ${SIGNING_KEYS} keys sign certificates here`)
  const issuer = caFieldsOf(new X509Certificate(ca.certPem))
  const { publicKey, privateKey } = generateKeyPairSync('ec', { namedCurve: 'prime256v1' })
  const spki = publicKey.export({ format: 'der', type: 'spki' })
  const tbs = seq(
    der(0xa0, der(0x02, Buffer.from([0x02]))),
    der(0x02, serialNumber()),
    signer.algorithm,
    issuer.subject,
    seq(time(new Date(now.getTime() - 300_000)), time(new Date(now.getTime() + days * 86_400_000))), // five minutes back: a client whose clock is a little behind
    name(dnsNames[0]!),
    spki,
    der(0xa3, seq(
      extension('2.5.29.15', true, der(0x03, Buffer.from([0x05, 0xa0]))), // digitalSignature (bit 0) and keyEncipherment (bit 2)
      extension('2.5.29.37', false, seq(oid('1.3.6.1.5.5.7.3.1'))), // serverAuth
      extension('2.5.29.17', false, seq(...dnsNames.map((n) => der(0x82, Buffer.from(n))))),
      extension('2.5.29.35', false, seq(der(0x80, issuer.keyId))),
      extension('2.5.29.14', false, der(0x04, keyIdOf(spki))),
    )),
  )
  return { certPem: pem('CERTIFICATE', signTbs(tbs, signer)), keyPem: privateKey.export({ format: 'pem', type: 'pkcs8' }) as string }
}

// ---- what to make, from what is stored

/** The entries to make, given which are stored. Throws, naming entries, for a state it cannot complete without replacing a stored value. */
export function plan(present: ReadonlySet<string>): { pair: boolean; derivePublic: boolean; tokens: string[]; ca: boolean } {
  const hasPrivate = present.has(AUTH_PRIVATE)
  const heldTokens = TOKENS.filter((t) => present.has(t.key)).map((t) => t.key)
  if (!hasPrivate && (present.has(AUTH_PUBLIC) || heldTokens.length > 0)) {
    const orphans = [...(present.has(AUTH_PUBLIC) ? [AUTH_PUBLIC] : []), ...heldTokens]
    throw new Error(`${orphans.join(', ')} ${orphans.length === 1 ? 'is' : 'are'} kept without ${AUTH_PRIVATE}: a new pair would orphan what the old one signed, and a key cannot be derived from its public half. Nothing was written; remove them, or give the private key.`)
  }
  if (present.has(CA_CERT) !== present.has(CA_KEY)) throw new Error(`${present.has(CA_CERT) ? CA_CERT : CA_KEY} is kept without ${present.has(CA_CERT) ? CA_KEY : CA_CERT}: a new authority would orphan the kept half. Nothing was written.`)
  return { pair: !hasPrivate, derivePublic: hasPrivate && !present.has(AUTH_PUBLIC), tokens: TOKENS.filter((t) => !present.has(t.key)).map((t) => t.key), ca: !present.has(CA_CERT) }
}

/** The values to add to what is kept, by entry. `kept` is the record as it is (and any given keys). */
export function makeMissing(kept: Readonly<Record<string, string>>, now: Date = new Date()): Record<string, string> {
  const todo = plan(new Set(Object.keys(kept).filter((k) => (ENTRIES as readonly string[]).includes(k) && kept[k] !== '')))
  const out: Record<string, string> = {}
  let privatePem = kept[AUTH_PRIVATE]
  if (todo.pair) {
    const pair = newAuthPair()
    privatePem = pair.privatePem
    out[AUTH_PRIVATE] = pair.privatePem
    out[AUTH_PUBLIC] = pair.publicPem
  } else if (todo.derivePublic) out[AUTH_PUBLIC] = publicOf(privatePem!)
  for (const t of TOKENS) if (todo.tokens.includes(t.key)) out[t.key] = mintToken(privatePem!, t.scope)
  if (todo.ca) {
    const ca = newCa(now)
    out[CA_CERT] = ca.certPem
    out[CA_KEY] = ca.keyPem
  }
  return out
}

/** How long before an issuer's certificate expires the status says so. */
export const ISSUER_WARN_DAYS = 30

/**
 * With certificates.issuer, what keys.caSecret gives: the issuer's certificate (ca.crt first, the authority above an intermediate issuer's
 * own certificate, else tls.crt), and what is wrong with it. Its key must not be there: the control layer's account can read the platform
 * namespace's Secrets, and an issuer's authority may be trusted far beyond the platform. Problems fail the pass; warnings go in the status.
 */
export function issuerCaFindings(given: Readonly<Record<string, string>>, now: Date = new Date()): { cert?: string; problems: string[]; warnings: string[] } {
  const problems: string[] = [], warnings: string[] = []
  if (given['tls.key']) problems.push("keys.caSecret: holds tls.key; with certificates.issuer give the issuer's certificate alone (ca.crt or tls.crt): the control layer can read the platform namespace's Secrets")
  const cert = given['ca.crt'] || given['tls.crt'] || undefined
  if (!cert) return { problems: [...problems, 'keys.caSecret: holds no ca.crt or tls.crt'], warnings }
  try {
    const c = new X509Certificate(cert)
    if (!c.ca) problems.push("keys.caSecret: the issuer's certificate is not an authority")
    if (c.validFromDate.getTime() > now.getTime()) problems.push(`keys.caSecret: the issuer's certificate is not valid until ${c.validFromDate.toISOString()}`)
    if (c.validToDate.getTime() < now.getTime()) problems.push("keys.caSecret: the issuer's certificate has expired")
    else if (c.validToDate.getTime() - now.getTime() < ISSUER_WARN_DAYS * 86_400_000) warnings.push(`keys.caSecret: the issuer's certificate expires on ${c.validToDate.toISOString()}: give its successor before then`)
  } catch { problems.push("keys.caSecret: the issuer's certificate is not a certificate") }
  return { cert, problems, warnings }
}

/** Whether what is kept is whole and right: every problem, by entry, naming a property and never a value. Empty when all is well. */
export function keyProblems(kept: Readonly<Record<string, string>>, now: Date = new Date()): string[] {
  const out: string[] = []
  const has = (e: string) => typeof kept[e] === 'string' && kept[e] !== ''
  for (const e of ENTRIES) if (!has(e)) out.push(`${e}: absent`)
  if (has(AUTH_PRIVATE) && has(AUTH_PUBLIC)) {
    try { if (publicOf(kept[AUTH_PRIVATE]!).trim() !== kept[AUTH_PUBLIC]!.trim()) out.push(`${AUTH_PUBLIC}: is not the public half of ${AUTH_PRIVATE}`) } catch { out.push(`${AUTH_PRIVATE}: not a private key`) }
    for (const t of TOKENS) if (has(t.key) && verifiedScope(kept[t.key]!, kept[AUTH_PUBLIC]!) !== t.scope) out.push(`${t.key}: not signed by the kept key with scope ${t.scope}`)
  }
  if (has(CA_CERT)) {
    try {
      const cert = new X509Certificate(kept[CA_CERT]!)
      if (!cert.ca) out.push(`${CA_CERT}: not an authority`)
      if (new Date(cert.validTo).getTime() < now.getTime()) out.push(`${CA_CERT}: expired`)
      if (has(CA_KEY) && !cert.checkPrivateKey(createPrivateKey(kept[CA_KEY]!))) out.push(`${CA_KEY}: is not the key of ${CA_CERT}`)
    } catch { out.push(`${CA_CERT}: not a certificate`) }
  }
  return out
}
