import type { Env, Principal } from "./types.ts";

export const DEFAULT_ACCOUNTS_JWKS_URL = "https://accounts.svc.plus/.well-known/jwks.json";

interface JwkKey {
  kty: string;
  crv?: string;
  kid?: string;
  alg?: string;
  use?: string;
  x?: string;
  n?: string;
  e?: string;
}

interface JwksDocument {
  keys?: JwkKey[];
}

interface JwtHeader {
  alg?: string;
  kid?: string;
  typ?: string;
}

interface JwtClaims {
  sub?: string;
  user_id?: string;
  uid?: string;
  email?: string;
  role?: string;
  roles?: string[];
  exp?: number;
  nbf?: number;
}

interface CachedJwks {
  fetchedAt: number;
  keys: Map<string, { kty: string; cryptoKey: CryptoKey }>;
}

const JWKS_CACHE_TTL_MS = 5 * 60 * 1000;
const jwksCache = new Map<string, CachedJwks>();

export function clearJwksCache(): void {
  jwksCache.clear();
}

function base64UrlDecode(input: string): Uint8Array {
  const padded = input.replace(/-/g, "+").replace(/_/g, "/") + "=".repeat((4 - (input.length % 4)) % 4);
  const bin = atob(padded);
  const bytes = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) {
    bytes[i] = bin.charCodeAt(i);
  }
  return bytes;
}

function constantTimeEqual(a: string, b: string): boolean {
  const enc = new TextEncoder();
  const ab = enc.encode(a);
  const bb = enc.encode(b);
  if (ab.length !== bb.length) return false;
  let diff = 0;
  for (let i = 0; i < ab.length; i++) {
    diff |= ab[i] ^ bb[i];
  }
  return diff === 0;
}

export function verifySchedulerRequest(headers: Headers, env: Env): boolean {
  const expected = (env.TASK_SCHEDULER_TOKEN || "").trim();
  if (!expected) return false;
  let provided = (headers.get("x-task-scheduler-token") || "").trim();
  if (!provided) {
    const auth = (headers.get("authorization") || "").trim();
    if (auth.toLowerCase().startsWith("bearer ")) {
      provided = auth.slice(7).trim();
    }
  }
  if (!provided) return false;
  return constantTimeEqual(provided, expected);
}

async function importJwk(key: JwkKey): Promise<{ kty: string; cryptoKey: CryptoKey } | null> {
  if (key.kty === "OKP" && key.crv === "Ed25519" && key.x) {
    const cryptoKey = await crypto.subtle.importKey(
      "jwk",
      { kty: "OKP", crv: "Ed25519", x: key.x, ext: true },
      { name: "Ed25519" },
      false,
      ["verify"]
    );
    return { kty: "OKP", cryptoKey };
  }
  if (key.kty === "RSA" && key.n && key.e) {
    const cryptoKey = await crypto.subtle.importKey(
      "jwk",
      { kty: "RSA", n: key.n, e: key.e, alg: "RS256", ext: true },
      { name: "RSASSA-PKCS1-v1_5", hash: "SHA-256" },
      false,
      ["verify"]
    );
    return { kty: "RSA", cryptoKey };
  }
  return null;
}

async function loadJwks(jwksUrl: string, fetcher: typeof fetch): Promise<Map<string, { kty: string; cryptoKey: CryptoKey }>> {
  const res = await fetcher(jwksUrl, { method: "GET" });
  if (!res.ok) {
    throw new Error(`failed to fetch jwks: HTTP ${res.status}`);
  }
  const doc = (await res.json()) as JwksDocument;
  const keys = new Map<string, { kty: string; cryptoKey: CryptoKey }>();
  const list = Array.isArray(doc.keys) ? doc.keys : [];
  for (let i = 0; i < list.length; i++) {
    const k = list[i];
    try {
      const imported = await importJwk(k);
      if (imported) {
        keys.set(k.kid || `key-${i}`, imported);
      }
    } catch {
      // skip unsupported JWK entry
    }
  }
  jwksCache.set(jwksUrl, { fetchedAt: Date.now(), keys });
  return keys;
}

async function resolveKey(
  jwksUrl: string,
  kid: string | undefined,
  fetcher: typeof fetch
): Promise<{ kty: string; cryptoKey: CryptoKey }> {
  const cached = jwksCache.get(jwksUrl);
  const pick = (keys: Map<string, { kty: string; cryptoKey: CryptoKey }>) => {
    if (kid) return keys.get(kid);
    if (keys.size === 1) return keys.values().next().value;
    return undefined;
  };

  if (cached && Date.now() - cached.fetchedAt < JWKS_CACHE_TTL_MS) {
    const hit = pick(cached.keys);
    if (hit) return hit;
  }

  const fresh = await loadJwks(jwksUrl, fetcher);
  const hit = pick(fresh);
  if (!hit) {
    throw new Error(`signing key ${kid || "(default)"} not found in jwks`);
  }
  return hit;
}

export async function verifyBearerToken(
  authHeader: string | null | undefined,
  env: Env,
  fetcher: typeof fetch = fetch
): Promise<Principal> {
  const raw = (authHeader || "").trim();
  if (!raw.toLowerCase().startsWith("bearer ")) {
    throw new Error("missing bearer token");
  }
  const token = raw.slice(7).trim();
  const parts = token.split(".");
  if (parts.length !== 3) {
    throw new Error("malformed jwt");
  }

  const decoder = new TextDecoder();
  const header = JSON.parse(decoder.decode(base64UrlDecode(parts[0]))) as JwtHeader;
  const claims = JSON.parse(decoder.decode(base64UrlDecode(parts[1]))) as JwtClaims;
  const sigBytes = base64UrlDecode(parts[2]);
  const signingInput = new TextEncoder().encode(`${parts[0]}.${parts[1]}`);

  const jwksUrl = (env.ACCOUNTS_JWKS_URL || DEFAULT_ACCOUNTS_JWKS_URL).trim();

  if (header.alg === "EdDSA") {
    const key = await resolveKey(jwksUrl, header.kid, fetcher);
    if (key.kty !== "OKP") throw new Error("jwks key is not Ed25519");
    const ok = await crypto.subtle.verify({ name: "Ed25519" }, key.cryptoKey, sigBytes, signingInput);
    if (!ok) throw new Error("invalid EdDSA signature");
  } else if (header.alg === "RS256") {
    const key = await resolveKey(jwksUrl, header.kid, fetcher);
    if (key.kty !== "RSA") throw new Error("jwks key is not RSA");
    const ok = await crypto.subtle.verify({ name: "RSASSA-PKCS1-v1_5" }, key.cryptoKey, sigBytes, signingInput);
    if (!ok) throw new Error("invalid RS256 signature");
  } else if (header.alg === "HS256") {
    const secret = (env.JWT_ACCESS_SECRET || "").trim();
    if (!secret) throw new Error("HS256 secret not configured");
    const hmacKey = await crypto.subtle.importKey(
      "raw",
      new TextEncoder().encode(secret),
      { name: "HMAC", hash: "SHA-256" },
      false,
      ["verify"]
    );
    const ok = await crypto.subtle.verify("HMAC", hmacKey, sigBytes, signingInput);
    if (!ok) throw new Error("invalid HS256 signature");
  } else {
    throw new Error(`unsupported jwt alg: ${header.alg || "none"}`);
  }

  const nowSec = Math.floor(Date.now() / 1000);
  if (typeof claims.exp === "number" && claims.exp > 0 && nowSec >= claims.exp) {
    throw new Error("token expired");
  }
  if (typeof claims.nbf === "number" && claims.nbf > 0 && nowSec < claims.nbf - 30) {
    throw new Error("token not yet valid");
  }

  const sub = (claims.sub || claims.user_id || claims.uid || "").trim();
  if (!sub) {
    throw new Error("missing subject claim");
  }

  const roles = Array.isArray(claims.roles)
    ? claims.roles
    : claims.role
      ? [claims.role]
      : undefined;

  return {
    sub,
    email: claims.email,
    roles,
  };
}
