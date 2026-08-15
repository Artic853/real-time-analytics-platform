package com.analytics.streaming;

import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.SparkSession;

import java.io.IOException;
import java.io.UncheckedIOException;

/**
 * Per-batch commit markers, used to make an append-only sink skip work it has already done.
 *
 * <h2>What this buys, and what it does not</h2>
 * {@code foreachBatch} is <b>at-least-once</b>: after a failure the engine replays the last batch,
 * and Spark makes no promise that the side effects inside the callback ran only once. For the
 * Redis sink that does not matter, because writing the same key with the same value twice is
 * harmless. For an append to Parquet it matters a great deal: the second run appends a second
 * copy of every row, and nothing downstream can tell the copies apart.
 *
 * <p>A marker file named after the batch id turns "did I already write batch 47?" into a cheap
 * filesystem existence check. On replay the batch is skipped and the duplicate never happens.
 *
 * <p><b>The honest caveat:</b> the write and the marker are two operations, not one transaction.
 * If the executor writes the data files and the driver dies before the marker is created, the
 * replay writes the rows again. The window is small but it is not zero, so this sink is
 * "effectively once except across a crash in that window", not exactly once. Closing it properly
 * needs a sink with atomic commits, which means a table format such as Delta or Iceberg where the
 * data files and the metadata commit land together. That is the right answer for a production
 * warehouse and it is deliberately out of scope here; what is not acceptable is pretending plain
 * Parquet appends are transactional when they are not.
 */
final class CommitMarkers {

    private CommitMarkers() {
    }

    /**
     * Whether this batch has already been written by an earlier attempt.
     *
     * @param spark     the session, for its Hadoop configuration
     * @param markerDir directory holding the markers
     * @param batchId   the micro-batch id
     * @return true if a marker exists
     */
    static boolean alreadyCommitted(SparkSession spark, String markerDir, long batchId) {
        Path marker = markerPath(markerDir, batchId);
        try {
            FileSystem fs = marker.getFileSystem(spark.sparkContext().hadoopConfiguration());
            return fs.exists(marker);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read commit marker " + marker, e);
        }
    }

    /**
     * Records that this batch has been written.
     *
     * @param spark     the session, for its Hadoop configuration
     * @param markerDir directory holding the markers
     * @param batchId   the micro-batch id
     */
    static void markCommitted(SparkSession spark, String markerDir, long batchId) {
        Path marker = markerPath(markerDir, batchId);
        try {
            FileSystem fs = marker.getFileSystem(spark.sparkContext().hadoopConfiguration());
            fs.mkdirs(marker.getParent());
            // overwrite=false: if two attempts race, the loser sees the marker already exists,
            // which is exactly the outcome we want rather than an error.
            if (!fs.exists(marker)) {
                fs.create(marker, false).close();
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot write commit marker " + marker, e);
        }
    }

    private static Path markerPath(String markerDir, long batchId) {
        return new Path(markerDir, "batch-" + batchId + ".committed");
    }
}
