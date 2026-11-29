package com.aijoin.benchmark;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.solr.client.solrj.jetty.CloudJettySolrClient;
import org.apache.solr.client.solrj.response.QueryResponse;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.params.ModifiableSolrParams;

/**
 * Measures one-sku lookups: every iteration draws a random sku id and asks each selected parser for
 * the product that sku points to. The supported arms mirror {@link Searcher#localParams}:
 *
 * <ul>
 *   <li>{@code aijoin} asks {@code products} with {@code {!auxIndexJoin cache=false
 *       fromIndex=skus from=PRODUCT_ID_FK to=ID}ID:S...} -- the from-side filter matches exactly
 *       one sku, so the join index is read at one child docid.
 *   <li>{@code join} and {@code jointop} ask {@code products} with the same query through the
 *       basic join (string keys) and its top-level-docValues variant.
 *   <li>{@code joinnum} asks {@code products} with the same join on the numeric key mirror; the
 *       from-side filter is still the sku's string id.
 *   <li>{@code joinglob} asks the co-located {@code products_skus} with {@code
 *       {!globalOrdinalsJoin cache=false score=none joinField=PRODUCT_ID_FK which='brand:[* TO
 *       *]' }ID:S...} -- a deliberately non-restrictive product-side filter: every product has a
 *       brand, so it selects all products and leaves the join alone to decide.
 * </ul>
 *
 * <p>All selected arms run on the same id, so every iteration is a paired comparison; the order is
 * shuffled per iteration from a fixed seed, so no arm is always first on a fresh searcher. There are
 * no writes and no commits: the only one-time cost is the first query, which is why it is printed
 * separately (with {@code --warmup=0} it carries {@code {!aijoin}}'s lazy join-index build and
 * {@code {!globalOrdinalsJoin}}'s ordinal-map build).
 *
 * <p>Ids are drawn from {@code RANDOM_SEED}, so two runs with the same {@code --seed} and {@code
 * --query-count} execute the same ids. Each run writes its own folder, {@code
 * reports/<yyMMdd-HHmm>-single-sku-<parsers>-<queryCount>}, holding one CSV per arm (the standard
 * per-query format, {@code round} always 1), {@code sku-ids.txt} (the id behind each iteration) and
 * {@code args.txt}.
 *
 * <p>Usage:
 *
 * <pre>
 *   searchSingleSku --solr-url=&lt;solrBaseUrl&gt; [--parsers=&lt;join,aijoin,joinnum,jointop,joinglob&gt;]
 *                   [--query-count=&lt;n&gt;] [--warmup=&lt;n&gt;] [--seed=&lt;long&gt;]
 * </pre>
 */
public class SearchSingleSku {

  private static final List<String> ALL_ARMS =
      List.of("join", "aijoin", "joinnum", "jointop", "joinglob");
  private static final List<String> DEFAULT_ARMS = List.of("aijoin", "joinglob");

  /** The product-side filter of the global-ordinals arm: matches every product, restricts nothing. */
  private static final String ANY_PRODUCT = Constants.BRAND + ":[* TO *]";

  private static final String USAGE =
      "Usage: searchSingleSku --solr-url=<solrBaseUrl>"
          + " [--parsers=<join,aijoin,joinnum,jointop,joinglob>] [--query-count=<n>]"
          + " [--warmup=<n>] [--seed=<long>]";

  private static final Set<String> OPTIONS =
      Set.of("solr-url", "parsers", "query-count", "warmup", "seed");

  public static void main(String[] args) throws Exception {
    Map<String, String> opts = parseOptions(args);
    if (opts == null || !opts.containsKey("solr-url")) {
      System.err.println(USAGE);
      System.exit(1);
    }
    String solrUrl = opts.get("solr-url");
    int queryCount = Integer.parseInt(opts.getOrDefault("query-count", "100"));
    int warmup = Integer.parseInt(opts.getOrDefault("warmup", "0"));
    long seed = Long.parseLong(opts.getOrDefault("seed", String.valueOf(Constants.RANDOM_SEED)));
    if (queryCount < 1 || warmup < 0) {
      throw new IllegalArgumentException("queryCount must be >= 1; warmup must be >= 0");
    }
    List<String> arms = parseArms(opts.getOrDefault("parsers", String.join(",", DEFAULT_ARMS)));
    if (arms == null) {
      System.err.println(USAGE);
      System.exit(1);
    }

    Path reportDir =
        Path.of(
            "reports",
            String.format(
                "%s-single-sku-%s-%d",
                LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyMMdd-HHmm")),
                String.join("_", arms),
                queryCount));
    Files.createDirectories(reportDir);
    Files.writeString(reportDir.resolve("args.txt"), String.join(" ", args) + System.lineSeparator());
    System.out.println("Writing reports to " + reportDir);

    try (CloudJettySolrClient client = new CloudJettySolrClient.Builder(List.of(solrUrl)).build()) {
      Random ids = new Random(seed);
      Random armOrder = new Random(seed + 1);

      if (warmup > 0) {
        System.out.printf("Warming up: %d skus x %d parsers (results discarded)...%n", warmup,
            arms.size());
        for (int i = 0; i < warmup; i++) {
          String skuId = nextSkuId(ids);
          for (String arm : arms) {
            runOne(client, arm, -1, skuId);
          }
        }
      }

      Map<String, Searcher.Result[]> results = new HashMap<>();
      for (String arm : arms) {
        results.put(arm, new Searcher.Result[queryCount]);
      }
      List<String> skuIds = new ArrayList<>(queryCount);
      System.out.printf(
          "Running %d random skus through %s (seed %d)...%n", queryCount, arms, seed);
      long startNanos = System.nanoTime();
      for (int i = 0; i < queryCount; i++) {
        String skuId = nextSkuId(ids);
        skuIds.add(skuId);
        List<String> order = new ArrayList<>(arms);
        Collections.shuffle(order, armOrder);
        for (String arm : order) {
          results.get(arm)[i] = runOne(client, arm, i, skuId);
        }
      }
      double elapsedSec = (System.nanoTime() - startNanos) / 1e9;
      System.out.printf("Wall clock: %.1fs (%.2f queries/s, %d queries)%n",
          elapsedSec, (double) arms.size() * queryCount / elapsedSec, arms.size() * queryCount);
      // the CSV rows are indexed by iteration; this maps an iteration back to the sku it asked for
      Files.write(reportDir.resolve("sku-ids.txt"), skuIds);

      Map<String, Path> csvs = new HashMap<>();
      for (String arm : arms) {
        Path csv = reportDir.resolve("singlesku-results-" + arm + ".csv");
        Searcher.writeCsv(csv, 1, results.get(arm), false);
        csvs.put(arm, csv);
      }

      for (String arm : arms) {
        printArm(arm, results.get(arm), csvs.get(arm), warmup);
      }
      printComparison(arms, results);
    }
    System.out.println("Single-sku benchmark complete.");
  }

  /** The storefront id of a uniformly drawn sku, e.g. {@code S75166063}. */
  private static String nextSkuId(Random rnd) {
    return Indexer.skuId(rnd.nextInt(Constants.SKU_COUNT));
  }

  /**
   * One arm's query for one sku, as issued: the arms differ in parser, collection, join key and
   * product-side filter; the from-side filter is the same single sku id in every case.
   */
  private static String query(String arm, String skuId) {
    String fromFilter = Constants.SKU_ID + ":" + skuId;
    String strKeys =
        " fromIndex=" + Constants.SKUS_COLLECTION
            + " from=" + Constants.PRODUCT_ID_FK
            + " to=" + Constants.PRODUCT_ID;
    return switch (arm) {
      case "join" -> "{!join cache=false score=none" + strKeys + "}" + fromFilter;
      case "jointop" ->
          "{!join cache=false score=none method=topLevelDV" + strKeys + "}" + fromFilter;
      case "joinnum" ->
          "{!join cache=false score=none"
              + " fromIndex=" + Constants.SKUS_COLLECTION
              + " from=" + Constants.PRODUCT_ID_FK_NUM
              + " to=" + Constants.PRODUCT_ID_NUM
              + "}"
              + fromFilter;
      case "aijoin" -> "{!auxIndexJoin cache=false" + strKeys + "}" + fromFilter;
      case "joinglob" ->
          "{!globalOrdinalsJoin cache=false score=none joinField="
              + Constants.PRODUCT_ID_FK
              + " which='"
              + ANY_PRODUCT
              + "' }"
              + fromFilter;
      default -> throw new IllegalArgumentException("unknown arm: " + arm);
    };
  }

  private static String collection(String arm) {
    return "joinglob".equals(arm) ? Constants.PRODSKUS_COLLECTION : Constants.PRODUCTS_COLLECTION;
  }

  private static Searcher.Result runOne(
      CloudJettySolrClient client, String arm, int index, String skuId) {
    ModifiableSolrParams params = new ModifiableSolrParams();
    params.set(CommonParams.Q, query(arm, skuId));
    // rows=0, exact count: the answer is whether the sku's product is there
    params.set(CommonParams.ROWS, 0);
    params.set(CommonParams.MIN_EXACT_COUNT, Integer.MAX_VALUE);
    long t0 = System.nanoTime();
    try {
      QueryResponse rsp = client.query(collection(arm), params);
      long wallMs = (System.nanoTime() - t0) / 1_000_000L;
      Integer qTime = rsp.getQTime();
      return new Searcher.Result(
          index, qTime == null ? -1 : qTime, wallMs, rsp.getResults().getNumFound(), null);
    } catch (Exception e) {
      long wallMs = (System.nanoTime() - t0) / 1_000_000L;
      System.err.println("Query " + index + " (" + arm + ") failed: " + e);
      return new Searcher.Result(index, -1, wallMs, -1L, e.toString().replace(',', ';'));
    }
  }

  private static void printArm(String arm, Searcher.Result[] results, Path csv, int warmup) {
    long errors = Arrays.stream(results).filter(r -> r.error() != null).count();
    int[] qTimes =
        Arrays.stream(results)
            .filter(r -> r.error() == null)
            .mapToInt(Searcher.Result::qTimeMs)
            .sorted()
            .toArray();
    long[] walls =
        Arrays.stream(results)
            .filter(r -> r.error() == null)
            .mapToLong(Searcher.Result::wallMs)
            .sorted()
            .toArray();

    System.out.println();
    System.out.printf("==== {!%s} on '%s' ====%n", arm, collection(arm));
    System.out.printf("queries run   : %d (errors: %d)%n", results.length, errors);
    if (qTimes.length == 0) {
      return;
    }
    Set<Long> founds =
        Arrays.stream(results)
            .filter(r -> r.error() == null)
            .map(Searcher.Result::numFound)
            .collect(Collectors.toSet());
    System.out.printf("first query   : %d ms (%s)%n", firstMeasured(results),
        warmup == 0 ? "first on the searcher, so it carries any one-time build" : "after warmup");
    System.out.printf(
        "QTime (ms)    : min=%d p50=%d p90=%d p95=%d p99=%d max=%d avg=%.1f%n",
        qTimes[0],
        percentile(qTimes, 50),
        percentile(qTimes, 90),
        percentile(qTimes, 95),
        percentile(qTimes, 99),
        qTimes[qTimes.length - 1],
        Arrays.stream(qTimes).average().orElse(Double.NaN));
    System.out.printf(
        "client (ms)   : min=%d p50=%d p95=%d max=%d  [QTime + network]%n",
        walls[0],
        percentile(walls, 50),
        percentile(walls, 95),
        walls[walls.length - 1]);
    System.out.printf("numFound      : %s%n",
        founds.equals(Set.of(1L)) ? "all 1" : founds + " (expected {1})");
    System.out.printf("per-query CSV : %s%n", csv);
  }

  private static int firstMeasured(Searcher.Result[] results) {
    return results.length > 0 && results[0].qTimeMs() >= 0 ? results[0].qTimeMs() : -1;
  }

  private static void printComparison(List<String> arms, Map<String, Searcher.Result[]> results) {
    System.out.println();
    System.out.println("==== single-sku summary ====");

    // sorted QTimes per arm; arms whose every query failed drop out of the comparison
    Map<String, int[]> qTimesByArm = new HashMap<>();
    for (String arm : arms) {
      int[] qTimes =
          Arrays.stream(results.get(arm))
              .filter(r -> r.error() == null)
              .mapToInt(Searcher.Result::qTimeMs)
              .sorted()
              .toArray();
      if (qTimes.length > 0) {
        qTimesByArm.put(arm, qTimes);
      }
    }
    if (qTimesByArm.isEmpty()) {
      System.out.println("no successful queries to compare");
      return;
    }
    int fastest =
        qTimesByArm.keySet().stream()
            .mapToInt(a -> percentile(qTimesByArm.get(a), 50))
            .min()
            .orElseThrow();
    int width = arms.stream().mapToInt(String::length).max().orElse(4);

    String armFormat = "%-" + width + "s";
    System.out.printf(armFormat + "  %7s %7s %7s %9s  %9s%n", "arm", "p50", "p90", "p99", "first",
        "vs fastest");
    for (String arm : arms) {
      if (!qTimesByArm.containsKey(arm)) {
        System.out.printf(armFormat + "  %7s%n", arm, "(all failed)");
        continue;
      }
      int[] q = qTimesByArm.get(arm);
      int med = percentile(q, 50);
      String ratio;
      if (med == fastest) {
        ratio = "---";
      } else if (fastest <= 0) {
        ratio = String.format("+%d ms", med); // sub-millisecond baseline: a ratio says nothing
      } else {
        ratio = String.format("%.1fx", (double) med / fastest);
      }
      System.out.printf(armFormat + "  %7d %7d %7d %9d  %9s%n", arm, med, percentile(q, 90),
          percentile(q, 99), firstMeasured(results.get(arm)), ratio);
    }

    // numFound must agree on every iteration: the whole comparison rests on it
    String reference = arms.stream().filter(qTimesByArm::containsKey).findFirst().orElseThrow();
    long mismatches = 0;
    long compared = 0;
    for (String arm : arms) {
      if (arm.equals(reference) || !qTimesByArm.containsKey(arm)) {
        continue;
      }
      for (Searcher.Result r : results.get(reference)) {
        Searcher.Result other = results.get(arm)[r.index()];
        if (r.error() != null || other.error() != null) {
          continue;
        }
        compared++;
        if (other.numFound() != r.numFound()) {
          mismatches++;
        }
      }
    }
    if (compared == 0) {
      System.out.println("numFound     : no cross-arm comparison (one usable parser)");
    } else {
      System.out.printf("numFound     : %d disagreements over %d paired queries vs %s%n",
          mismatches, compared, reference);
    }
  }

  private static int percentile(int[] sorted, int p) {
    int idx = Math.min(sorted.length - 1, Math.max(0, (int) Math.ceil(p / 100.0 * sorted.length) - 1));
    return sorted[idx];
  }

  private static long percentile(long[] sorted, int p) {
    int idx = Math.min(sorted.length - 1, Math.max(0, (int) Math.ceil(p / 100.0 * sorted.length) - 1));
    return sorted[idx];
  }

  /** Parses {@code --parsers}: a comma-separated subset of the supported arms, in the given order. */
  private static List<String> parseArms(String value) {
    List<String> arms = new ArrayList<>();
    for (String arm : value.split(",")) {
      if (!ALL_ARMS.contains(arm)) {
        System.err.println("Unknown parser '" + arm + "'; supported: " + String.join(",", ALL_ARMS));
        return null;
      }
      if (arms.contains(arm)) {
        System.err.println("Duplicate parser: " + arm);
        return null;
      }
      arms.add(arm);
    }
    if (arms.isEmpty()) {
      System.err.println("--parsers must name at least one of: " + String.join(",", ALL_ARMS));
      return null;
    }
    return arms;
  }

  /** Parses {@code --name=value} and {@code --name value}; returns null on anything unexpected. */
  private static Map<String, String> parseOptions(String[] args) {
    Map<String, String> opts = new HashMap<>();
    for (int i = 0; i < args.length; i++) {
      String arg = args[i];
      if (!arg.startsWith("--")) {
        System.err.println("Unexpected argument: " + arg);
        return null;
      }
      String name = arg.substring(2);
      String value;
      int eq = name.indexOf('=');
      if (eq >= 0) {
        value = name.substring(eq + 1);
        name = name.substring(0, eq);
      } else if (i + 1 < args.length) {
        value = args[++i];
      } else {
        System.err.println("Missing value for --" + name);
        return null;
      }
      if (!OPTIONS.contains(name)) {
        System.err.println("Unknown option: --" + name);
        return null;
      }
      if (opts.put(name, value) != null) {
        System.err.println("Duplicate option: --" + name);
        return null;
      }
    }
    return opts;
  }
}
