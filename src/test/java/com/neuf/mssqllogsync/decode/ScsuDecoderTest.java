package com.neuf.mssqllogsync.decode;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Fixtures are real captured bytes from SQL Server 2019 (RTM-CU32-GDR) via fn_dblog
 * on ROW/PAGE-compressed tables.
 */
class ScsuDecoderTest {

    /** nvc1: REPLICATE(N'A',200) -> odd stream: 41*200 + 0x10 pad. */
    @Test
    void decodesAsciiRunCompressedStream() {
        byte[] b = new byte[201];
        Arrays.fill(b, 0, 200, (byte) 0x41);
        b[200] = 0x10; // odd-length pad
        assertEquals("A".repeat(200), ScsuDecoder.decode(b));
    }

    /** nvc2: 中文测试ABC stored verbatim UTF-16LE (14 bytes, even -> no compression). */
    @Test
    void evenLengthStreamIsRawUtf16Le() {
        byte[] b = "中文测试ABC".getBytes(StandardCharsets.UTF_16LE);
        assertEquals(14, b.length);
        assertEquals("中文测试ABC", ScsuDecoder.decode(b));
    }

    /** é x200: 0xE9 (U+00E9) single bytes under the identity window + 0x10 pad. */
    @Test
    void decodesLatin1RangeUnderIdentityWindow() {
        byte[] b = new byte[201];
        Arrays.fill(b, 0, 200, (byte) 0xE9);
        b[200] = 0x10;
        assertEquals("é".repeat(200), ScsuDecoder.decode(b));
    }

    /** α x200: 1F FB defines window 7 (FixedOffset[2]=0x370), then C1 (0xC1+0x370-0x80=U+03B1). */
    @Test
    void definesDynamicWindowThenDecodesHighBytes() {
        byte[] b = new byte[203];
        b[0] = 0x1F;
        b[1] = (byte) 0xFB;
        Arrays.fill(b, 2, 202, (byte) 0xC1);
        b[202] = 0x10; // odd-length pad
        assertEquals("α".repeat(200), ScsuDecoder.decode(b));
    }

    /** я x200: 0x12 selects pre-initialised window 2 (D[2]=0x400), then CF (0xCF+0x400-0x80=U+044F). */
    @Test
    void selectsPreinitialisedDynamicWindow() {
        byte[] b = new byte[201];
        b[0] = 0x12;
        Arrays.fill(b, 1, 201, (byte) 0xCF);
        assertEquals("я".repeat(200), ScsuDecoder.decode(b));
    }

    /**
     * zs row 6 (real capture):
     * A é α(via 0E 03B1) я(via 03 CF window-2 quote) 中(0E 4E2D) 😀(0E D83D + 0E DE00)
     * then 'x'*100 and the trailing 0x10 pad.
     */
    @Test
    void decodesMixedScriptsWithQuotesAndWindows() {
        byte[] b = new byte[117];
        int i = 0;
        b[i++] = 0x41;                                                       // 'A'
        b[i++] = (byte) 0xE9;                                                // 'é' identity window
        b[i++] = 0x0E; b[i++] = 0x03; b[i++] = (byte) 0xB1;                  // α (UTF-16BE quote)
        b[i++] = 0x03; b[i++] = (byte) 0xCF;                                 // я (window-2 next-byte quote)
        b[i++] = 0x0E; b[i++] = 0x4E; b[i++] = 0x2D;                         // 中
        b[i++] = 0x0E; b[i++] = (byte) 0xD8; b[i++] = 0x3D;                  // 😀 high surrogate
        b[i++] = 0x0E; b[i++] = (byte) 0xDE; b[i++] = 0x00;                  // 😀 low surrogate
        Arrays.fill(b, i, 116, (byte) 0x78);                                 // 'x' x100
        b[116] = 0x10;                                                        // pad
        assertEquals("Aéαя中😀" + "x".repeat(100), ScsuDecoder.decode(b));
    }

    @Test
    void rejectsNullInput() {
        assertThrows(IllegalArgumentException.class, () -> ScsuDecoder.decode(null));
    }
}
