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
 * Measures one-sku lookups: every iteration draws a random sku id and asks both parsers for the
 * product that sku points to.
 *
 * <ul>
 *   <li>{@code aijoin} asks {@code products} with {@code {!auxIndexJoin cache=false
 *       fromIndex=skus from=PRODUCT_ID_FK to=ID}ID:S...} -- the from-side filter matches exactly
 *       one sku, so the join index is read at one child docid.
 *   <li>{@code joinglob} asks the co-located {@code products_skus} with {@code {!globalOrdinalsJoin
 *       cache=false score=none joinField=PRODUCT_ID_FK which='brand:[* TO *]' }ID:S...} -- a
 *       deliberately non-restrictive product-side filter: every product has a brand, so it selects
 *       all products and leaves the join alone to decide.
 * </ul>
 *
 * <p>Both arms run on the same id, so every iteration is a paired comparison; the order is shuffled
 * per iteration from a fixed seed, so neither arm is always first on a fresh searcher. There are no
 * writes and no commits: the only one-time cost is the first query, which is why it is printed
 * separately (with {@code --warmup=0} it carries {@code {!aijoin}}'s lazy join-index build and
 * {@code {!globalOrdinalsJoin}}'s ordinal-map build).
 *
 * <p>Ids are drawn from {@code RANDOM_SEED}, so two runs with the same {@code --seed} and {@code
 * --query-count} execute the same ids. Each run writes its own folder, {@code
 * reports/<yyMMdd-HHmm>-single-sku-<queryCount>}, holding one CSV per arm (the standard per-query
 * format, {@code round} always 1), {@code sku-ids.txt} (the id behind each iteration) and {@code
 * args.txt}.
 *
 * <p>Usage:
 *
 * <pre>
 *   searchSingleSku --solr-url=&lt;solrBaseUrl&gt; [--query-count=&lt;n&gt;] [--warmup=&lt;n&gt;]
 *                   [--seed=&lt;long&gt;]
 * </pre>
 */
public class SearchSingleSku {

  private static final String AIJOIN = "aijoin";
  private static final String JOINGLOB = "joinglob";
  private static final List<String> ARMS = List.of(AIJOIN, JOINGLOB);

  /** The product-side filter of the global-ordinals arm: matches every product, restricts nothing. */
  private static final String ANY_PRODUCT = Constants.BRAND + ":[* TO *]";

  private static final String USAGE =
      "Usage: searchSingleSku --solr-url=<solrBaseUrl> [--query-count=<n>] [--warmup=<n>] [--seed=<long>]";

  private static final Set<String> OPTIONS = Set.of("solr-url", "query-count", "warmup", "seed");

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

    Path reportDir =
        Path.of(
            "reports",
            String.format(
                "%s-single-sku-%d",
                LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyMMdd-HHmm")), queryCount));
    Files.createDirectories(reportDir);
    Files.writeString(reportDir.resolve("args.txt"), String.join(" ", args) + System.lineSeparator());
    System.out.println("Writing reports to " + reportDir);

    try (CloudJettySolrClient client = new CloudJettySolrClient.Builder(List.of(solrUrl)).build()) {
      Random ids = new Random(seed);
      Random armOrder = new Random(seed + 1);

      if (warmup > 0) {
        System.out.printf("Warming up: %d skus x %d arms (results discarded)...%n", warmup, ARMS.size());
        for (int i = 0; i < warmup; i++) {
          String skuId = nextSkuId(ids);
          for (String arm : ARMS) {
            runOne(client, arm, -1, skuId);
          }
        }
      }

      Map<String, Searcher.Result[]> results = new HashMap<>();
      for (String arm : ARMS) {
        results.put(arm, new Searcher.Result[queryCount]);
      }
      List<String> skuIds = new ArrayList<>(queryCount);
      System.out.printf(
          "Running %d random skus through {!auxIndexJoin} and {!globalOrdinalsJoin} (seed %d)...%n",
          queryCount, seed);
      long startNanos = System.nanoTime();
      for (int i = 0; i < queryCount; i++) {
        String skuId = nextSkuId(ids);
        skuIds.add(skuId);
        List<String> order = new ArrayList<>(ARMS);
        Collections.shuffle(order, armOrder);
        for (String arm : order) {
          results.get(arm)[i] = runOne(client, arm, i, skuId);
        }
      }
      double elapsedSec = (System.nanoTime() - startNanos) / 1e9;
      System.out.printf("Wall clock: %.1fs (%.2f queries/s, %d queries)%n",
          elapsedSec, 2.0 * queryCount / elapsedSec, 2 * queryCount);
      // the CSV rows are indexed by iteration; this maps an iteration back to the sku it asked for
      Files.write(reportDir.resolve("sku-ids.txt"), skuIds);

      Map<String, Path> csvs = new HashMap<>();
      for (String arm : ARMS) {
        Path csv = reportDir.resolve("singlesku-results-" + arm + ".csv");
        Searcher.writeCsv(csv, 1, results.get(arm), false);
        csvs.put(arm, csv);
      }

      for (String arm : ARMS) {
        printArm(arm, results.get(arm), csvs.get(arm), warmup);
      }
      printComparison(results);
    }
    System.out.println("Single-sku benchmark complete.");
  }

  /** The storefront id of a uniformly drawn sku, e.g. {@code S75166063}. */
  private static String nextSkuId(Random rnd) {
    return Indexer.skuId(rnd.nextInt(Constants.SKU_COUNT));
  }

  /**
   * One arm's query for one sku, as issued: the two arms differ in parser, collection, and the
   * product-side filter, everything else is identical.
   */
  private static String query(String arm, String skuId) {
    String fromFilter = Constants.SKU_ID + ":" + skuId;
    return switch (arm) {
      case AIJOIN ->
          "{!auxIndexJoin cache=false fromIndex="
              + Constants.SKUS_COLLECTION
              + " from="
              + Constants.PRODUCT_ID_FK
              + " to="
              + Constants.PRODUCT_ID
              + "}"
              + fromFilter;
      case JOINGLOB ->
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
    return switch (arm) {
      case AIJOIN -> Constants.PRODUCTS_COLLECTION;
      case JOINGLOB -> Constants.PRODSKUS_COLLECTION;
      default -> throw new IllegalArgumentException("unknown arm: " + arm);
    };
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

  private static void printComparison(Map<String, Searcher.Result[]> results) {
    int[] aijoin = Arrays.stream(results.get(AIJOIN)).filter(r -> r.error() == null)
        .mapToInt(Searcher.Result::qTimeMs).sorted().toArray();
    int[] glob = Arrays.stream(results.get(JOINGLOB)).filter(r -> r.error() == null)
        .mapToInt(Searcher.Result::qTimeMs).sorted().toArray();
    long mismatches =
        Arrays.stream(results.get(AIJOIN))
            .filter(r -> r.error() == null)
            .filter(r -> {
              Searcher.Result other = results.get(JOINGLOB)[r.index()];
              return other.error() == null && other.numFound() != r.numFound();
            })
            .count();

    System.out.println();
    System.out.println("==== single-sku summary ====");
    if (aijoin.length == 0 || glob.length == 0) {
      System.out.println("too few successful queries to compare");
      return;
    }
    int aijoinP50 = percentile(aijoin, 50);
    int globP50 = percentile(glob, 50);
    System.out.printf("p50          : aijoin %d ms, joinglob %d ms%n", aijoinP50, globP50);
    System.out.printf("first measured: aijoin %d ms, joinglob %d ms%n",
        firstMeasured(results.get(AIJOIN)), firstMeasured(results.get(JOINGLOB)));
    if (aijoinP50 > 0 && globP50 > 0) {
      double ratio = (double) Math.max(aijoinP50, globP50) / Math.min(aijoinP50, globP50);
      System.out.printf("p50 ratio    : %s is %.1fx faster%n",
          aijoinP50 <= globP50 ? "aijoin" : "joinglob", ratio);
    }
    System.out.printf("numFound     : %d disagreements over %d paired queries%n",
        mismatches, aijoin.length);
  }

  private static int percentile(int[] sorted, int p) {
    int idx = Math.min(sorted.length - 1, Math.max(0, (int) Math.ceil(p / 100.0 * sorted.length) - 1));
    return sorted[idx];
  }

  private static long percentile(long[] sorted, int p) {
    int idx = Math.min(sorted.length - 1, Math.max(0, (int) Math.ceil(p / 100.0 * sorted.length) - 1));
    return sorted[idx];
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
