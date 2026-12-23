/** What Rust says about bytes that are not UTF-8, or an empty text if they are. */
export function utf8Error(b: Uint8Array): string {
  for (let i = 0; i < b.length;) {
    const c = b[i]!, size = c < 0x80 ? 1 : c < 0xc2 ? 0 : c < 0xe0 ? 2 : c < 0xf0 ? 3 : c < 0xf5 ? 4 : 0;
    if (size === 0) return `invalid utf-8 sequence of 1 bytes from index ${i}`;
    for (let k = 1; k < size; k++) {
      const x = b[i + k], least = k > 1 ? 0x80 : c === 0xe0 ? 0xa0 : c === 0xf0 ? 0x90 : 0x80, most = k > 1 ? 0xbf : c === 0xed ? 0x9f : c === 0xf4 ? 0x8f : 0xbf;
      if (x === undefined) return `incomplete utf-8 byte sequence from index ${i}`;
      if (x < least || x > most) return `invalid utf-8 sequence of ${k} bytes from index ${i}`;
    }
    i += size;
  }
  return '';
}
