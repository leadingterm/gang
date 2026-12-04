import com.google.devtools.build.lib.exec.Protos.SpawnExec;
import com.google.devtools.build.lib.exec.SpawnLogReconstructor;
import java.nio.file.Files;
import java.nio.file.Path;

class CacheDigests {
    public static void main(String[] args) throws Exception {
        try (var log = new SpawnLogReconstructor(Files.newInputStream(Path.of(args[0])))) {
            SpawnExec spawn;
            while ((spawn = log.read()) != null) {
                if (spawn.getMnemonic().equals("Rustc")
                        && spawn.getTargetLabel().endsWith("//:aws_sdk_s3")) {
                    if (!spawn.hasDigest()) {
                        throw new IllegalStateException("aws_sdk_s3 execution lacks a digest");
                    }
                    var digest = spawn.getDigest();
                    System.out.printf(
                            "%s\t%d\t%b%n", digest.getHash(), digest.getSizeBytes(), spawn.getCacheHit());
                    return;
                }
            }
        }
        throw new IllegalStateException("aws_sdk_s3 execution missing from log");
    }
}
