# Releasing Pyranid

## Release verification

Use JDK 25 for the publication build so the generated Javadocs include their bundled font resources. The published library's Java 17 baseline is unchanged.

Before cutting a release, run the [development verification checks](CONTRIBUTING.md#development-verification) from the `pyranid/` project directory, including the relevant integration suites.

At the start of each release cycle, set `japicmp.baseline.version` in `pom.xml` to the most recent published release. Remove exclusions for APIs already absent from that baseline. Run `mvn verify` against the new baseline before changing public APIs, so compatibility checks also protect APIs introduced in the previous release.

Once the comparison baseline advances past 4.9.0, remove the five japicmp exclusions for the generic return types on `StatementContext.Builder` and run the strict comparison again.

To verify the release profile without signing or uploading artifacts:

```bash
mvn -Pcoverage,release -Dgpg.skip=true clean verify
```

Build the final candidate with network access and without Maven's `-o`/`--offline` flag. The Javadoc plugin
omits configured external links in offline mode, so an otherwise successful offline build does not produce
the intended annotation links. Check the generated JSpecify and JSR-305 annotation links in the final JAR.

## Release bookkeeping checklist

During development, keep the `-SNAPSHOT` version and point installation examples at the most recent
published artifacts. For this release, use core `4.10.0` and OpenTelemetry adapter `1.4.1`. The POMs
record the reproducible-build timestamp. The user handles Git commits and staging.

- Review both core API reports against 4.9.0. The unfiltered report lists the two
  [deprecated mapper-cache removals](COMPATIBILITY.md#intentional-removals-in-4100)
  allowed by the strict check. Compare the adapter against 1.4.0.
- Keep the `release-4-10-0` and `release-4-9-0` changelog anchors stable. Keep historical
  migration guidance attached to the release that introduced it.
- Verify the website and the README installation examples against the final Maven coordinates.
  Regenerate `public/llms-full.txt` with the website build. Verify internal links and downloaded
  examples, including the SQLite migration example that accompanies the 4.9.0 recipe.
  Check each link in README and COMPATIBILITY against the matching release candidate, including its
  fragment. Verify site anchors such as `/docs/resultset-mapping#reading-a-cursor-valued-column`
  against the rendered site and Javadoc member anchors against the generated API pages. Release the
  matching site revision with the Maven artifacts and repeat the link check against the deployed site.
- Inspect the exact candidate's library, sources and Javadoc JARs. The core Javadoc should include
  `Row`, `RowMapper`, the new `Query` overloads, `TransactionRetryResult.getCompletion()`, and the
  SQL-array factory and accessor. Verify links to external APIs and annotation definitions.
- For an authorized release, publish the Maven artifacts and matching Javadocs, then deploy
  the website and publish the README updates. Check the Maven downloads and public Javadoc links.

After an actual release, start the next development cycle explicitly, advance the compatibility baseline to the
published artifact and remove obsolete exceptions. Do not infer those version/baseline changes from a successful
local verification run.

## Staging the Javadoc site

Build both candidates with JDK 25 and the release verification command above. Extract the verified
Javadoc JARs into local staging directories for inspection before publication. Run these commands from
the directory containing the core and adapter checkouts:

```bash
javadoc_stage="$(mktemp -d)"
unzip -q pyranid/target/pyranid-4.10.0-javadoc.jar -d "$javadoc_stage/core"
unzip -q pyranid-otel/target/pyranid-otel-1.4.1-javadoc.jar -d "$javadoc_stage/otel"
test -s "$javadoc_stage/core/com/pyranid/Row.html"
test -s "$javadoc_stage/otel/com/pyranid/otel/OpenTelemetryMetricsCollector.html"
```

Inspect method anchors, external links, annotation types and bundled fonts. Record SHA-256 digests of the
library, sources and Javadoc JARs. If signing or deployment rebuilds a candidate, compare its digests and
rerun relevant checks before publication.

## Signing and publishing

Artifact signing and Maven Central publishing are isolated in the `release` profile. Use `mvn -P release deploy` only when publishing a release or snapshot; normal local and CI `verify` runs do not require GPG credentials. Automatic publishing is intentionally disabled: after deployment validation succeeds, review and publish the deployment in the Central Publisher Portal.
