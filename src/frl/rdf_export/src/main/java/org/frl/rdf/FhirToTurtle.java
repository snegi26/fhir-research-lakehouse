package org.frl.rdf;

import ca.uhn.fhir.context.FhirContext;
import ca.uhn.fhir.parser.IParser;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import org.hl7.fhir.r4.model.Bundle;
import org.hl7.fhir.r4.model.IdType;
import org.hl7.fhir.r4.model.Resource;

/**
 * Converts FHIR R4 JSON collection bundles (one per patient) into FHIR RDF Turtle, one resource per
 * Turtle document, concatenated into one {@code .ttl} file per input bundle.
 *
 * <p>Usage: {@code java -jar fhir-rdf-export.jar <input-dir> <output-dir> <base-url>}
 */
public final class FhirToTurtle {

  private FhirToTurtle() {}

  public static void main(String[] args) throws IOException {
    if (args.length != 3) {
      System.err.println("usage: fhir-rdf-export <input-dir> <output-dir> <base-url>");
      System.exit(2);
    }
    Path input = Path.of(args[0]);
    Path output = Path.of(args[1]);
    String base = args[2].endsWith("/") ? args[2].substring(0, args[2].length() - 1) : args[2];
    Files.createDirectories(output);

    FhirContext ctx = FhirContext.forR4();
    IParser json = ctx.newJsonParser();
    IParser rdf = ctx.newRDFParser();

    List<Path> files;
    try (Stream<Path> s = Files.list(input)) {
      files = s.filter(p -> p.toString().endsWith(".json")).sorted().toList();
    }
    int resources = 0;
    for (Path file : files) {
      Bundle bundle = json.parseResource(Bundle.class, Files.readString(file, StandardCharsets.UTF_8));
      StringBuilder out = new StringBuilder();
      for (Bundle.BundleEntryComponent entry : bundle.getEntry()) {
        Resource resource = entry.getResource();
        resource.setIdElement(new IdType(base, resource.fhirType(), resource.getIdPart(), null));
        out.append(rdf.encodeResourceToString(resource)).append('\n');
        resources++;
      }
      String name = file.getFileName().toString().replaceAll("\\.json$", ".ttl");
      Files.writeString(output.resolve(name), out.toString(), StandardCharsets.UTF_8);
    }
    System.out.printf("{\"files\": %d, \"resources\": %d}%n", files.size(), resources);
  }
}
