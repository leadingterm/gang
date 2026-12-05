import com.google.devtools.build.lib.exec.Protos.SpawnExec;
import com.google.devtools.build.lib.exec.SpawnLogReconstructor;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

class CacheDigests {
    public static void main(String[] args) throws Exception {
        Set<String> expected = new HashSet<>(List.of(args).subList(1, args.length));
        if (expected.isEmpty()) {
            throw new IllegalArgumentException("expected at least one Rust crate name");
        }
        Set<String> observed = new HashSet<>();
        try (var log = new SpawnLogReconstructor(Files.newInputStream(Path.of(args[0])))) {
            SpawnExec spawn;
            while ((spawn = log.read()) != null) {
                String label = spawn.getTargetLabel();
                String crate = label.substring(label.lastIndexOf(':') + 1);
                if (spawn.getMnemonic().equals("Rustc") && expected.contains(crate)) {
                    if (!spawn.hasDigest()) {
                        throw new IllegalStateException(label + " execution lacks a digest");
                    }
                    var digest = spawn.getDigest();
                    System.out.printf(
                            "%s\t%s\t%d\t%b%n", label, digest.getHash(), digest.getSizeBytes(), spawn.getCacheHit());
                    observed.add(crate);
                }
            }
        }
        if (!observed.containsAll(expected)) {
            var missing = new HashSet<>(expected);
            missing.removeAll(observed);
            throw new IllegalStateException("Rustc executions missing from log: " + missing);
        }
    }
}
