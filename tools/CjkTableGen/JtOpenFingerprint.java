// Prints a SHA-256 fingerprint of JTOpen's conversions for each CCSID, for the
// JtOpenFingerprints test in SharpSeries.Tests/Encoding/CjkEncodingTests.cs, which
// rebuilds the same text with SharpSeries's encodings and compares the hash. A match
// means SharpSeries converts every character and every byte code exactly as JTOpen.
//
// JTOpen (IBM Toolbox for Java) is licensed under the IBM Public License 1.0. This is
// a build-time tool and is not part of the shipped library.
//
// Usage (same class path as DumpCjkTables.java):
//
//   java -cp <jtopen-classes>[:jt400.jar] tools/CjkTableGen/JtOpenFingerprint.java 930:m 300:d 1027:s ...
//
// m = mixed (each code is decoded as 0E hi lo 0F), d = double-byte, s = single-byte.
// The fingerprinted text is one line per conversion, joined with "\n" (each line ends with it):
//   D <bytes hex> <utf-16 hex>  decoding of every code (00-FF or 0000-FFFF)
//   E <utf-16 hex> <bytes hex>  encoding of every non-surrogate BMP character, then of
//                               every multi-unit decoding above (in code order), then of
//                               a few fixed strings (see FIXED)
// Hex is upper case; "-" stands for empty.

import java.lang.reflect.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;

public class JtOpenFingerprint {
  static final String[] FIXED = { "A日b", "𠮷", "𐀀", "�", "\u001A" };

  public static void main(String[] args) throws Exception {
    Class<?> ct = Class.forName("com.ibm.as400.access.ConvTable");
    Method get = ct.getMethod("getTable", int.class, Class.forName("com.ibm.as400.access.AS400ImplRemote"));
    Method enc = ct.getMethod("stringToByteArray", String.class);
    Method dec = ct.getMethod("byteArrayToString", byte[].class, int.class, int.class);
    for (String arg : args) {
      int ccsid = Integer.parseInt(arg.split(":")[0]);
      String kind = arg.split(":")[1];
      Object table = get.invoke(null, ccsid, null);
      StringBuilder text = new StringBuilder();
      List<String> inputs = new ArrayList<>();
      for (int c = 0; c < 0x10000; c++) if (c < 0xD800 || c > 0xDFFF) inputs.add(String.valueOf((char) c));
      int codes = kind.equals("s") ? 0x100 : 0x10000;
      for (int code = 0; code < codes; code++) {
        byte[] b = kind.equals("m") ? new byte[] { 0x0E, (byte) (code >> 8), (byte) code, 0x0F }
                 : kind.equals("d") ? new byte[] { (byte) (code >> 8), (byte) code }
                 : new byte[] { (byte) code };
        String s = (String) dec.invoke(table, b, 0, b.length);
        text.append("D ").append(hex(b)).append(' ').append(hex(s)).append('\n');
        if (s.length() > 1) inputs.add(s);
      }
      inputs.addAll(Arrays.asList(FIXED));
      for (String s : inputs)
        text.append("E ").append(hex(s)).append(' ').append(hex((byte[]) enc.invoke(table, s))).append('\n');
      byte[] hash = MessageDigest.getInstance("SHA-256").digest(text.toString().getBytes(StandardCharsets.UTF_8));
      StringBuilder h = new StringBuilder();
      for (byte x : hash) h.append(String.format("%02x", x));
      System.out.println(ccsid + " " + h);
    }
  }

  static String hex(byte[] b) {
    StringBuilder sb = new StringBuilder();
    for (byte x : b) sb.append(String.format("%02X", x));
    return sb.length() == 0 ? "-" : sb.toString();
  }

  static String hex(String s) {
    StringBuilder sb = new StringBuilder();
    for (char x : s.toCharArray()) sb.append(String.format("%04X", (int) x));
    return sb.length() == 0 ? "-" : sb.toString();
  }
}
