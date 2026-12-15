// Generates the CJK conversion table resources embedded in SharpSeries
// (SharpSeries/Encoding/Tables/*.bin) from JTOpen's conversion tables.
//
// JTOpen (IBM Toolbox for Java) is licensed under the IBM Public License 1.0, the
// same license as SharpSeries. The tables are JTOpen's: this tool only loads them
// through JTOpen's own classes (so every per-CCSID fix-up JTOpen applies after
// decompressing, e.g. ConvTable300, is included) and writes them out in a compact
// binary form. It is a build-time tool and is not part of the shipped library.
//
// Usage (JDK 11+; JTOpen classes on the class path, either jt400.jar or the
// ConvTable*.java sources compiled against it):
//
//   java -cp <jtopen-classes>[:jt400.jar] tools/CjkTableGen/DumpCjkTables.java SharpSeries/Encoding/Tables
//
// Output files (raw DEFLATE, little-endian):
//   d<id>.bin  double-byte table: toUnicode[65536] and fromUnicode[65536] (16-bit
//              maps, each stored as delta-coded byte planes, see planes()), int count, then count x { ushort dbcsCode, byte length, ushort[length] utf16 }
//              for code points that map to more than one UTF-16 unit (surrogate pairs,
//              combining sequences, JTOpen's "triple" and "quad" mappings).
//   s<id>.bin  single-byte table: ushort toUnicode[256], byte fromUnicode[65536].
// <id> is the JTOpen table id (JTOpen names the halves of some mixed CCSIDs
// 1000xxx / 2000xxx). Identical tables are written once; the alias list is printed.

import java.io.*;
import java.lang.reflect.*;
import java.security.MessageDigest;
import java.util.*;
import java.util.zip.*;

public class DumpCjkTables {
    static final int[] MIXED = { 930, 933, 935, 937, 939, 1364, 1371, 1388, 1399, 5026, 5035 };
    static final int[] DOUBLE = { 300, 834, 835, 837, 4930, 4933, 16684, 4396, 4931, 8492, 9026, 9029, 13122 };
    static final int[] SINGLE = { 1027, 5123, 13121, 13124, 836, 291 };

    static Class<?> convTable, singleMap, doubleMap, mixedMap;
    static File outDir;
    static Map<String, Integer> written = new HashMap<>();

    public static void main(String[] args) throws Exception {
        outDir = new File(args[0]);
        outDir.mkdirs();
        convTable = Class.forName("com.ibm.as400.access.ConvTable");
        singleMap = Class.forName("com.ibm.as400.access.ConvTableSingleMap");
        doubleMap = Class.forName("com.ibm.as400.access.ConvTableDoubleMap");
        mixedMap = Class.forName("com.ibm.as400.access.ConvTableMixedMap");

        for (int ccsid : MIXED) {
            Object t = table(ccsid);
            Object sb = field(mixedMap, t, "sbTable_");
            Object db = field(mixedMap, t, "dbTable_");
            int sbId = writeSingle(sb), dbId = writeDouble(db);
            System.out.println("mixed " + ccsid + " = s" + sbId + " + d" + dbId);
        }
        for (int ccsid : DOUBLE) System.out.println("double " + ccsid + " = d" + writeDouble(table(ccsid)));
        for (int ccsid : SINGLE) System.out.println("single " + ccsid + " = s" + writeSingle(table(ccsid)));
    }

    static Object table(int ccsid) throws Exception {
        Method m = convTable.getMethod("getTable", int.class, Class.forName("com.ibm.as400.access.AS400ImplRemote"));
        return m.invoke(null, ccsid, null);
    }

    static Object field(Class<?> c, Object o, String name) throws Exception {
        Field f = c.getDeclaredField(name);
        f.setAccessible(true);
        return f.get(o);
    }

    static int ccsidOf(Object t) throws Exception { return (Integer) field(convTable, t, "ccsid_"); }

    static int writeSingle(Object t) throws Exception {
        char[] to = (char[]) field(singleMap, t, "toUnicode_");
        byte[] from = (byte[]) field(singleMap, t, "fromUnicode_");
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        DataOutputStream o = new DataOutputStream(bos);
        if (to.length != 256 || from.length != 65536) throw new IllegalStateException("single-byte table size");
        for (char c : to) le16(o, c);
        o.write(from);
        return write("s", ccsidOf(t), bos.toByteArray());
    }

    static int writeDouble(Object t) throws Exception {
        char[] to = (char[]) field(doubleMap, t, "toUnicode_");
        char[] from = (char[]) field(doubleMap, t, "fromUnicode_");
        char[][] sur = (char[][]) field(doubleMap, t, "toUnicodeSurrogate_");
        char[][] tri = (char[][]) field(doubleMap, t, "toUnicodeTriple_");
        char[][] quad = (char[][]) field(doubleMap, t, "toUnicodeQuad_");
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        DataOutputStream o = new DataOutputStream(bos);
        planes(o, to);
        planes(o, from);
        TreeMap<Integer, char[]> seqs = new TreeMap<>();
        for (char[][] a : new char[][][] { sur, tri, quad })
            if (a != null)
                for (int i = 0; i < a.length; i++)
                    if (a[i] != null) {
                        if (seqs.containsKey(i)) throw new IllegalStateException("duplicate sequence " + i);
                        seqs.put(i, a[i]);
                    }
        le32(o, seqs.size());
        for (Map.Entry<Integer, char[]> e : seqs.entrySet()) {
            le16(o, e.getKey());
            o.writeByte(e.getValue().length);
            for (char c : e.getValue()) le16(o, c);
        }
        return write("d", ccsidOf(t), bos.toByteArray());
    }

    static int write(String kind, int id, byte[] raw) throws Exception {
        String hash = kind + Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-256").digest(raw));
        Integer existing = written.get(hash);
        if (existing != null) return existing;
        written.put(hash, id);
        Deflater d = new Deflater(Deflater.BEST_COMPRESSION, true);
        d.setInput(raw);
        d.finish();
        ByteArrayOutputStream z = new ByteArrayOutputStream();
        byte[] buf = new byte[65536];
        while (!d.finished()) z.write(buf, 0, d.deflate(buf));
        try (FileOutputStream f = new FileOutputStream(new File(outDir, kind + id + ".bin"))) { z.writeTo(f); }
        return id;
    }

    // A 65536-entry char map as delta-coded byte planes (all low bytes, then all high
    // bytes, of entry[i] - entry[i-1]): runs of consecutive code points become runs
    // of identical bytes, which roughly halves the deflated size.
    static void planes(DataOutputStream o, char[] a) throws IOException {
        if (a.length != 65536) throw new IllegalStateException("double-byte table size");
        int[] d = new int[65536];
        for (int i = 0; i < 65536; i++) d[i] = (a[i] - (i == 0 ? 0 : a[i - 1])) & 0xFFFF;
        for (int i = 0; i < 65536; i++) o.writeByte(d[i] & 0xFF);
        for (int i = 0; i < 65536; i++) o.writeByte(d[i] >> 8);
    }

    static void le16(DataOutputStream o, int v) throws IOException { o.writeByte(v & 0xFF); o.writeByte((v >> 8) & 0xFF); }
    static void le32(DataOutputStream o, int v) throws IOException { le16(o, v & 0xFFFF); le16(o, v >>> 16); }
}
