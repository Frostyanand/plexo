declare module 'bencode' {
  export function decode(data: Uint8Array | Buffer): unknown
  export function encode(data: unknown): Buffer
  const bencode: {
    decode(data: Uint8Array | Buffer): unknown
    encode(data: unknown): Buffer
  }
  export default bencode
}
