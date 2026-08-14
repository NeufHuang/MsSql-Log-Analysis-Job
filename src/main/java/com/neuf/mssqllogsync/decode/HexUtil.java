package com.neuf.mssqllogsync.decode;

public final class HexUtil {

    private static final char[] HEX_CHARS = "0123456789ABCDEF".toCharArray();

    private HexUtil() {}

    public static String toHex(byte[] bytes) {
        if (bytes == null) return null;
        return toHex(bytes, 0, bytes.length);
    }

    public static String toHex(byte[] bytes, int off, int len) {
        if (bytes == null) return null;
        char[] out = new char[len * 2];
        for (int i = 0; i < len; i++) {
            int b = bytes[off + i] & 0xFF;
            out[i * 2]     = HEX_CHARS[b >>> 4];
            out[i * 2 + 1] = HEX_CHARS[b & 0x0F];
        }
        return new String(out);
    }
    /** Parse a plain hex string (no 0x prefix) into bytes. */
    public static byte[] parseHex(String hex) {
        if (hex == null) return null;
        byte[] out = new byte[hex.length() / 2];
        for (int i = 0; i < out.length; i++) {
            out[i] = (byte) Integer.parseInt(hex.substring(i * 2, i * 2 + 2), 16);
        }
        return out;
    }

    public static int readU8(byte[] b, int off) {
        return b[off] & 0xFF;
    }

    public static int readU16LE(byte[] b, int off) {
        return (b[off] & 0xFF) | ((b[off + 1] & 0xFF) << 8);
    }

    public static int readI32LE(byte[] b, int off) {
        return (b[off] & 0xFF)
                | ((b[off + 1] & 0xFF) << 8)
                | ((b[off + 2] & 0xFF) << 16)
                | ((b[off + 3] & 0xFF) << 24);
    }

    public static long readI64LE(byte[] b, int off) {
        return  ((long)(b[off] & 0xFF))
                | (((long)(b[off + 1] & 0xFF)) << 8)
                | (((long)(b[off + 2] & 0xFF)) << 16)
                | (((long)(b[off + 3] & 0xFF)) << 24)
                | (((long)(b[off + 4] & 0xFF)) << 32)
                | (((long)(b[off + 5] & 0xFF)) << 40)
                | (((long)(b[off + 6] & 0xFF)) << 48)
                | (((long)(b[off + 7] & 0xFF)) << 56);
    }

    public static boolean bitSet(byte[] bitmap, int bitPosition) {
        int byteIdx = bitPosition >>> 3;
        int bitIdx  = bitPosition & 7;
        if (byteIdx >= bitmap.length) return false;
        return ((bitmap[byteIdx] >>> bitIdx) & 1) == 1;
    }
}
