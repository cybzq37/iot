package cep.test;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Gate 4 (spec 9.3.1): module boundaries must hold at the bytecode level, not only
 * in the document. Three earlier defects (SnapshotCodec, Immutables, CoreConfig)
 * were all "the doc reads fine, the code does not compile".
 */
class DependencyDirectionTest {

    @Test
    void apiDoesNotReferenceCore() throws IOException {
        Path classes = classesRoot("cep/api/model/NormalizedEvent.class");
        List<String> offenders = new ArrayList<>();
        for (Path classFile : classFiles(classes)) {
            if (contains(classFile, "cep/core")) {
                offenders.add(classes.relativize(classFile).toString());
            }
        }
        assertTrue(offenders.isEmpty(), "cep-api must not reference cep-core: " + offenders);
    }

    @Test
    void coreDoesNotReferenceRuntime() throws IOException {
        Path classes = classesRoot("cep/core/CoreConfig.class");
        List<String> offenders = new ArrayList<>();
        for (Path classFile : classFiles(classes)) {
            if (contains(classFile, "cep/runtime")) {
                offenders.add(classes.relativize(classFile).toString());
            }
        }
        assertTrue(offenders.isEmpty(), "cep-core must not reference cep-runtime: " + offenders);
    }

    @Test
    void onlyThreePublicTypesEscapeTheCore() throws IOException {
        Path classes = classesRoot("cep/core/CoreConfig.class");
        Set<String> publicTypes = new TreeSet<>();
        for (Path classFile : classFiles(classes)) {
            String name = classes.relativize(classFile).toString()
                    .replace('\\', '.').replace('/', '.')
                    .replace(".class", "");
            if (name.contains("$")) {
                continue;
            }
            Class<?> type;
            try {
                type = Class.forName(name);
            } catch (ClassNotFoundException e) {
                continue;
            }
            if (java.lang.reflect.Modifier.isPublic(type.getModifiers())) {
                publicTypes.add(type.getSimpleName());
            }
        }
        assertEquals(Set.of("CoreConfig", "PartitionProcessor", "PartitionProcessors", "PartitionStats"),
                publicTypes, "unexpected public surface in cep.core");
    }

    private static Path classesRoot(String resource) {
        URL url = DependencyDirectionTest.class.getResource("/" + resource);
        assertNotNull(url, "classpath resource missing: " + resource);
        assertEquals("file", url.getProtocol(),
                "run the reactor build so modules resolve to target/classes, not jars");
        Path classFile = Paths.get(url.getPath().substring(1)).normalize();
        // <module>/target/classes/cep/...
        return classFile.getParent().getParent().getParent();
    }

    private static List<Path> classFiles(Path root) throws IOException {
        try (Stream<Path> stream = Files.walk(root)) {
            return stream.filter(p -> p.toString().endsWith(".class")).toList();
        }
    }

    private static boolean contains(Path classFile, String needle) throws IOException {
        byte[] bytes = Files.readAllBytes(classFile);
        byte[] target = needle.getBytes(StandardCharsets.UTF_8);
        outer:
        for (int i = 0; i + target.length <= bytes.length; i++) {
            for (int j = 0; j < target.length; j++) {
                if (bytes[i + j] != target[j]) {
                    continue outer;
                }
            }
            return true;
        }
        return false;
    }
}
