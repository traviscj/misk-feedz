package tcj.feedz

import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.time.Clock
import java.time.Instant
import java.time.LocalDateTime
import java.time.ZoneOffset
import java.time.temporal.ChronoUnit

// Everything in this file is plain JDBC: no misk, no Guice. FeedzModule wires it into a service.

/** [status] is the HTTP status the web actions answer with. */
class FeedzException(val status: Int, message: String) : RuntimeException(message)

internal fun badRequest(message: String): Nothing = throw FeedzException(400, message)
internal fun notFound(message: String): Nothing = throw FeedzException(404, message)
internal fun conflict(message: String): Nothing = throw FeedzException(409, message)

/** The one thing the library needs from its host: run [block] in a transaction on the feed database. */
interface FeedzDb {
  fun <T> tx(block: (Connection) -> T): T
}

/** One page request, as handed to a [FeedSource]'s fetch. Return rows with feed_sync_id > [after], ascending, at most [limit]. */
data class FeedQuery(
  val after: Long,
  val limit: Int,
  val shard: Int?,
  val shardCount: Int?,
  /** Every other query parameter of the request: the source's own filters. */
  val params: Map<String, String> = mapOf(),
) {
  /** `AND <alias>.shard % n = s`, or empty when the request is unsharded. */
  fun shardSql(alias: String? = null): String =
    if (shard == null) "" else "AND ${alias?.let { "$it." } ?: ""}shard % $shardCount = $shard"
}

/**
 * A feed: a table whose rows carry `feed_sync_id` (NULLed by every mutation), and how to read a page of it.
 * Build one with [feedSource] (typed entries) or [tableFeed] (raw rows).
 */
class FeedSource(
  val name: String,
  val table: String,
  /** SQL predicate a pending row must satisfy to be published, e.g. `shard >= 0`. Rows failing it are counted as held. */
  val publishWhere: String? = null,
  internal val syncId: (Any) -> Long?,
  /** null = the generic `SELECT *` fetch. */
  internal val fetch: ((FeedQuery) -> List<Any>)?,
) {
  init {
    require(NAME_RE.matches(name)) { "feed name '$name' must match ${NAME_RE.pattern}" }
    require(IDENT_RE.matches(table)) { "feed table '$table' must be a plain identifier" }
  }

  private companion object {
    val NAME_RE = Regex("[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
    val IDENT_RE = Regex("[A-Za-z_][A-Za-z0-9_]*")
  }
}

/** A feed whose entries are the service's own DTOs. [syncId] reads an entry's feed_sync_id; [fetch] runs the query. */
@Suppress("UNCHECKED_CAST")
fun <T : Any> feedSource(name: String, table: String, publishWhere: String? = null, syncId: (T) -> Long?, fetch: (FeedQuery) -> List<T>): FeedSource =
  FeedSource(name, table, publishWhere, { syncId(it as T) }, fetch)

/** A feed served straight from its table: each entry is the row, column name -> value. */
fun tableFeed(name: String, table: String = name, publishWhere: String? = null): FeedSource =
  FeedSource(name, table, publishWhere, { (it as Map<*, *>)["feed_sync_id"] as Long? }, null)

class FeedRegistry(sources: Collection<FeedSource>) {
  private val byName: Map<String, FeedSource> = LinkedHashMap<String, FeedSource>().also { m ->
    for (s in sources) require(m.put(s.name, s) == null) { "feed '${s.name}' is registered twice" }
  }

  val names: List<String> get() = byName.keys.toList()
  val all: List<FeedSource> get() = byName.values.toList()

  operator fun get(feed: String): FeedSource = byName[feed] ?: notFound("no feed '$feed' (have: ${byName.keys.joinToString()})")
}

data class FeedPage(
  val feed: String,
  val entries: List<Any>,
  /** The feed_sync_id of the last entry: pass it as the next `after` (stateless) or commit it (server-side cursor). Unchanged when the page is empty. */
  val cursor: Long,
  val consumer: String? = null,
)

/**
 * The tables are the feed. Every mutation NULLs a row's feed_sync_id; this assigns fresh,
 * monotonically increasing ids from `sequences`, one transaction per batch. A republished row gets
 * a new, higher id, so a consumer paging `feed_sync_id > cursor` sees every row's latest state at
 * least once (intermediate states may be skipped: it is a state feed, not an event log).
 *
 * Ids are allocated and committed under the sequence row lock, so they become visible in order: a
 * consumer never sees N+1 and later has N appear behind its cursor. That holds for any number of
 * publishers on one database.
 */
class FeedPublisher(private val db: FeedzDb, private val registry: FeedRegistry, private val batch: Int = 500) {
  /** Drains feeds; returns rows published. A paused feed is skipped unless [force]. [only] restricts the run to one feed. */
  @Synchronized
  fun publishAll(only: String? = null, force: Boolean = false): Int =
    (if (only != null) listOf(registry[only]) else registry.all).sumOf { feed ->
      var total = 0
      do {
        val n = publishBatch(feed, force)
        total += n
      } while (n == batch)
      total
    }

  /** Persisted per feed, so a pause survives restarts. */
  fun setEnabled(feed: String, enabled: Boolean) {
    registry[feed]
    db.tx { c ->
      c.exec("INSERT IGNORE INTO sequences (name, value) VALUES (?, 0)", feed)
      c.exec("UPDATE sequences SET publishing_enabled = ? WHERE name = ?", enabled, feed)
    }
  }

  private fun publishBatch(feed: FeedSource, force: Boolean): Int = db.tx { c ->
    val pendingSql = "FROM ${feed.table} WHERE feed_sync_id IS NULL${feed.publishWhere?.let { " AND ($it)" } ?: ""}"
    // Cheap unlocked probe first so an idle feed costs one index lookup per tick.
    if (c.select("SELECT id $pendingSql LIMIT 1") { 1 }.isEmpty()) return@tx 0
    c.exec("INSERT IGNORE INTO sequences (name, value) VALUES (?, 0)", feed.name)
    val (current, enabled) = c.select("SELECT value, publishing_enabled FROM sequences WHERE name = ? FOR UPDATE", feed.name) { it.getLong(1) to it.getBoolean(2) }.first()
    if (!enabled && !force) return@tx 0
    val pending = c.select("SELECT id $pendingSql ORDER BY id LIMIT $batch") { it.getLong(1) }
    var seq = current
    c.prepareStatement("UPDATE ${feed.table} SET feed_sync_id = ? WHERE id = ? AND feed_sync_id IS NULL").use { ps ->
      for (id in pending) {
        ps.setLong(1, ++seq)
        ps.setLong(2, id)
        ps.addBatch()
      }
      ps.executeBatch()
    }
    c.exec("UPDATE sequences SET value = ? WHERE name = ?", seq, feed.name)
    pending.size
  }
}

/** One row of `feed_cursors`. [token] is the decimal feed_sync_id the consumer last committed; null = from the start. */
data class Cursor(
  val consumer: String,
  val feed: String,
  val shard: Int,
  val shardCount: Int,
  val token: String?,
  val enabled: Boolean,
  val createdAt: Instant,
  /** Operator changes only: enable/disable, seek, reshard. */
  val updatedAt: Instant,
  /** The last time a commit moved [token]. */
  val lastAdvancedAt: Instant?,
) {
  val position: Long get() = token?.toLong() ?: 0L
}

/**
 * Server-side consumer positions. Consumers only ever [open] and [commit] (forward-only); everything
 * else is an operator action and is what moves `updated_at`.
 */
class CursorStore(private val db: FeedzDb, private val registry: FeedRegistry, private val clock: Clock) {
  /** The cursor for one shard of a consumer, created (enabled, from the start) on first use. */
  fun open(consumer: String, feed: String, shard: Int = 0, shardCount: Int = 1): Cursor {
    registry[feed]
    checkConsumer(consumer)
    if (shardCount < 1 || shard !in 0 until shardCount) badRequest("need 0 <= shard < shard_count")
    return db.tx { c ->
      val now = now()
      val rows = rows(c, consumer, feed, lock = false)
      if (rows.none { it.shard == shard }) {
        rows.firstOrNull { it.shardCount != shardCount }?.let { mismatch(it, shardCount) }
        c.exec("INSERT IGNORE INTO feed_cursors (consumer, feed, shard, shard_count, token, enabled, created_at, updated_at) VALUES (?,?,?,?,NULL,1,?,?)", consumer, feed, shard, shardCount, now, now)
      }
      val cur = rows(c, consumer, feed, lock = false).first { it.shard == shard }
      if (cur.shardCount != shardCount) mismatch(cur, shardCount)
      cur
    }
  }

  /** One shard's cursor as it stands, without creating it. */
  fun get(consumer: String, feed: String, shard: Int = 0): Cursor? {
    registry[feed]
    return db.tx { c -> rows(c, consumer, feed, lock = false).firstOrNull { it.shard == shard } }
  }

  /**
   * Records that the consumer has processed everything up to [token]. Forward-only: a token at or
   * behind the cursor is a no-op (false). A disabled cursor refuses, so a consumer finishing a batch
   * it fetched before an operator stepped in cannot undo the operator's seek.
   */
  fun commit(consumer: String, feed: String, shard: Int, token: Long): Boolean {
    registry[feed]
    return db.tx { c ->
      val cur = rows(c, consumer, feed, lock = true).firstOrNull { it.shard == shard } ?: notFound("no cursor $consumer/$feed shard $shard")
      if (!cur.enabled) conflict("cursor $consumer/$feed shard $shard is disabled")
      if (token <= cur.position) return@tx false
      val head = c.select("SELECT value FROM sequences WHERE name = ?", feed) { it.getLong(1) }.firstOrNull() ?: 0L
      if (token > head) badRequest("token $token is past the end of feed '$feed' ($head)")
      c.exec("UPDATE feed_cursors SET token = ?, last_advanced_at = ? WHERE consumer = ? AND feed = ? AND shard = ?", token.toString(), now(), consumer, feed, shard) == 1
    }
  }

  /** Operator switch; [shard] null = every shard of the consumer. Returns rows changed. */
  fun setEnabled(consumer: String, feed: String, shard: Int?, enabled: Boolean): Int = operator(consumer, feed, shard) { c, shardSql, args ->
    c.exec("UPDATE feed_cursors SET enabled = ?, updated_at = ? WHERE consumer = ? AND feed = ? $shardSql AND enabled <> ?", enabled, now(), *args, enabled)
  }

  /** Operator rewind (or skip-ahead). [token] null or 0 = from the start. Does not touch last_advanced_at. */
  fun seek(consumer: String, feed: String, shard: Int?, token: Long?): Int = operator(consumer, feed, shard) { c, shardSql, args ->
    if (token != null && token < 0) badRequest("token must be >= 0")
    c.exec("UPDATE feed_cursors SET token = ?, updated_at = ? WHERE consumer = ? AND feed = ? $shardSql", token?.takeIf { it > 0 }?.toString(), now(), *args)
  }

  /**
   * Replaces a consumer's cursors with [shardCount] fresh ones, all at the lowest old position, so
   * nothing is skipped (rows between the old positions are delivered again). Disabled if any old
   * shard was.
   */
  fun reshard(consumer: String, feed: String, shardCount: Int): List<Cursor> {
    registry[feed]
    if (shardCount !in 1..1024) badRequest("need 1 <= shard_count <= 1024")
    return db.tx { c ->
      val old = rows(c, consumer, feed, lock = true)
      if (old.isEmpty()) notFound("no cursor $consumer/$feed")
      val token = old.minOf { it.position }.takeIf { it > 0 }?.toString()
      val enabled = old.all { it.enabled }
      val created = old.minOf { it.createdAt }
      val now = now()
      c.exec("DELETE FROM feed_cursors WHERE consumer = ? AND feed = ?", consumer, feed)
      for (s in 0 until shardCount) {
        c.exec("INSERT INTO feed_cursors (consumer, feed, shard, shard_count, token, enabled, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?)", consumer, feed, s, shardCount, token, enabled, utc(created), now)
      }
      rows(c, consumer, feed, lock = false)
    }
  }

  fun delete(consumer: String, feed: String): Int {
    registry[feed]
    return db.tx { c -> c.exec("DELETE FROM feed_cursors WHERE consumer = ? AND feed = ?", consumer, feed) }
  }

  fun list(): List<Cursor> = db.tx { c -> c.select("SELECT * FROM feed_cursors ORDER BY feed, consumer, shard", map = ::cursor) }

  private fun operator(consumer: String, feed: String, shard: Int?, update: (Connection, String, Array<Any?>) -> Int): Int {
    registry[feed]
    return db.tx { c ->
      val rows = rows(c, consumer, feed, lock = true)
      if (rows.none { shard == null || it.shard == shard }) notFound("no cursor $consumer/$feed${shard?.let { " shard $it" } ?: ""}")
      if (shard == null) update(c, "", arrayOf(consumer, feed)) else update(c, "AND shard = ?", arrayOf(consumer, feed, shard))
    }
  }

  private fun rows(c: Connection, consumer: String, feed: String, lock: Boolean): List<Cursor> =
    c.select("SELECT * FROM feed_cursors WHERE consumer = ? AND feed = ? ORDER BY shard${if (lock) " FOR UPDATE" else ""}", consumer, feed, map = ::cursor)

  private fun cursor(rs: ResultSet) = Cursor(
    rs.getString("consumer"), rs.getString("feed"), rs.getInt("shard"), rs.getInt("shard_count"), rs.getString("token"), rs.getBoolean("enabled"),
    rs.instant("created_at")!!, rs.instant("updated_at")!!, rs.instant("last_advanced_at"),
  )

  private fun mismatch(cur: Cursor, asked: Int): Nothing =
    conflict("cursor ${cur.consumer}/${cur.feed} has shard_count ${cur.shardCount}, not $asked: reshard it first")

  private fun checkConsumer(consumer: String) {
    if (!CONSUMER_RE.matches(consumer)) badRequest("consumer must match ${CONSUMER_RE.pattern}")
  }

  private fun now(): LocalDateTime = utc(clock.instant())

  private companion object {
    val CONSUMER_RE = Regex("[A-Za-z0-9][A-Za-z0-9_.:-]{0,254}")
  }
}

/**
 * An in-process consumer of one of this service's own feeds. [handle] gets each page in order; when
 * it returns, the cursor is committed. If it throws, nothing is committed and the same page comes
 * back next tick (at-least-once).
 */
class FeedConsumer(
  val name: String,
  val feed: String,
  val shardCount: Int = 1,
  val limit: Int = 100,
  val params: Map<String, String> = mapOf(),
  val handle: (List<Any>) -> Unit,
)

/** What the process knows about a consumer that the cursor table cannot say: is it polling, and did it fail. */
data class ConsumerState(val lastPollAt: Instant, val lastError: String?, val lastErrorAt: Instant?)

class Feedz(
  private val db: FeedzDb,
  val registry: FeedRegistry,
  val publisher: FeedPublisher,
  val cursors: CursorStore,
  private val consumers: Collection<FeedConsumer>,
  private val clock: Clock,
) {
  private val states = java.util.concurrent.ConcurrentHashMap<String, ConsumerState>()

  init {
    for (c in consumers) registry[c.feed]
    require(consumers.map { it.name to it.feed }.toSet().size == consumers.size) { "a consumer is registered twice for the same feed" }
  }

  /** Stateless page: the caller keeps its own position and passes it as [after]. */
  fun fetch(feed: String, after: Long = 0, limit: Int = 100, shard: Int? = null, shardCount: Int? = null, params: Map<String, String> = mapOf()): FeedPage {
    val source = registry[feed]
    if ((shard == null) != (shardCount == null)) badRequest("shard and shard_count go together")
    if (shard != null && (shardCount!! < 1 || shard !in 0 until shardCount)) badRequest("need 0 <= shard < shard_count")
    val q = FeedQuery(after.coerceAtLeast(0), limit.coerceIn(1, 1000), shard, shardCount, params)
    val entries = source.fetch?.invoke(q) ?: rawRows(source, q)
    return FeedPage(feed, entries, entries.lastOrNull()?.let(source.syncId) ?: q.after)
  }

  /**
   * Page after the consumer's server-side cursor (created on first use). Does not move the cursor:
   * [CursorStore.commit] the page's `cursor` once it is processed. A disabled cursor is a 409, not an
   * empty page, so a switched-off consumer cannot mistake itself for caught up.
   */
  fun fetchFor(consumer: String, feed: String, limit: Int = 100, shard: Int = 0, shardCount: Int = 1, params: Map<String, String> = mapOf()): FeedPage {
    val cur = cursors.open(consumer, feed, shard, shardCount)
    if (!cur.enabled) conflict("cursor $consumer/$feed shard $shard is disabled")
    val sharded = shardCount > 1
    return fetch(feed, cur.position, limit, shard.takeIf { sharded }, shardCount.takeIf { sharded }, params).copy(consumer = consumer)
  }

  /** One pass over the in-process consumers; returns entries handled. Failures are recorded per consumer, never thrown. */
  fun runConsumers(): Int {
    var handled = 0
    for (consumer in consumers) for (shard in 0 until consumer.shardCount) {
      val key = "${consumer.name}/${consumer.feed}/$shard"
      val previous = states[key]
      try {
        var rounds = 0
        do {
          if (!cursors.open(consumer.name, consumer.feed, shard, consumer.shardCount).enabled) break
          val page = fetchFor(consumer.name, consumer.feed, consumer.limit, shard, consumer.shardCount, consumer.params)
          if (page.entries.isEmpty()) break
          consumer.handle(page.entries)
          cursors.commit(consumer.name, consumer.feed, shard, page.cursor)
          handled += page.entries.size
        } while (page.entries.size >= consumer.limit && ++rounds < MAX_ROUNDS)
        states[key] = ConsumerState(clock.instant(), null, previous?.lastErrorAt)
      } catch (e: Exception) {
        states[key] = ConsumerState(clock.instant(), "${e.javaClass.simpleName}: ${e.message}".take(500), clock.instant())
      }
    }
    return handled
  }

  fun status(): FeedzStatus = db.tx { c ->
    val seqs = c.select("SELECT name, value, publishing_enabled FROM sequences") { it.getString(1) to (it.getLong(2) to it.getBoolean(3)) }.toMap()
    val feeds = registry.all.map { f ->
      val ok = f.publishWhere?.let { "($it)" } ?: "1"
      c.select("SELECT COUNT(*), COALESCE(SUM(feed_sync_id IS NULL AND $ok), 0), COALESCE(SUM(feed_sync_id IS NULL AND NOT $ok), 0) FROM ${f.table}") {
        FeedStatus(f.name, f.table, seqs[f.name]?.first ?: 0, it.getLong(1), it.getLong(2), it.getLong(3), seqs[f.name]?.second ?: true)
      }.first()
    }
    val inProcess = consumers.map { it.name to it.feed }.toSet()
    val cursors = c.select("SELECT * FROM feed_cursors ORDER BY feed, consumer, shard") { rs ->
      val consumer = rs.getString("consumer")
      val feed = rs.getString("feed")
      val shard = rs.getInt("shard")
      val token = rs.getString("token")
      val state = states["$consumer/$feed/$shard"]
      CursorStatus(
        consumer, feed, shard, rs.getInt("shard_count"), token,
        lag = seqs[feed]?.let { it.first - (token?.toLongOrNull() ?: 0L) },
        enabled = rs.getBoolean("enabled"),
        created_at = rs.instant("created_at").toString(),
        updated_at = rs.instant("updated_at").toString(),
        last_advanced_at = rs.instant("last_advanced_at")?.toString(),
        in_process = (consumer to feed) in inProcess,
        last_poll_at = state?.lastPollAt?.toString(),
        last_error = state?.lastError,
        last_error_at = state?.lastErrorAt?.toString(),
      )
    }
    FeedzStatus(clock.instant().toString(), feeds, cursors)
  }

  /** Fails with the reason when a table the library needs is missing or has the wrong columns. */
  fun checkSchema() {
    db.tx { c ->
      val probes = listOf(
        "sequences" to "SELECT name, value, publishing_enabled FROM sequences LIMIT 0",
        "feed_cursors" to "SELECT consumer, feed, shard, shard_count, token, enabled, created_at, updated_at, last_advanced_at FROM feed_cursors LIMIT 0",
      ) + registry.all.map { "${it.table} (feed '${it.name}')" to "SELECT id, feed_sync_id FROM ${it.table} LIMIT 0" }
      for ((what, sql) in probes) {
        try {
          c.select(sql) { 1 }
        } catch (e: java.sql.SQLException) {
          throw IllegalStateException("misk-feedz: table $what is missing or has the wrong columns (${e.message}). The canonical DDL is in tcj/feedz/schema.sql inside the misk-feedz jar: copy it into your migrations.", e)
        }
      }
    }
  }

  private fun rawRows(source: FeedSource, q: FeedQuery): List<Any> = db.tx { c ->
    c.select("SELECT * FROM ${source.table} WHERE feed_sync_id > ? ${q.shardSql()} ORDER BY feed_sync_id LIMIT ${q.limit}", q.after) { rs ->
      val md = rs.metaData
      LinkedHashMap<String, Any?>().also { row ->
        for (i in 1..md.columnCount) row[md.getColumnLabel(i)] = when (val v = rs.getObject(i)) {
          null, is String, is Boolean, is Long, is Int, is Double -> v
          is Number -> if (v is java.math.BigDecimal || v is Float) v.toDouble() else v.toLong()
          is ByteArray -> java.util.Base64.getEncoder().encodeToString(v)
          is LocalDateTime -> v.toString()
          else -> v.toString()
        }
      }
    }
  }

  private companion object {
    /** Pages one consumer shard may take per pass, so a deep backlog cannot starve the others. */
    const val MAX_ROUNDS = 20
  }
}

data class FeedStatus(
  val feed: String,
  val table: String,
  /** The highest feed_sync_id handed out. */
  val sequence: Long,
  val rows: Long,
  /** Changed rows waiting for the publisher. */
  val pending: Long,
  /** Changed rows the feed's publishWhere is holding back. */
  val held: Long,
  val publishing_enabled: Boolean,
)

data class CursorStatus(
  val consumer: String,
  val feed: String,
  val shard: Int,
  val shard_count: Int,
  val token: String?,
  /** Ids between the cursor and the head of the feed: an upper bound on entries left (ids of other shards and of republished rows count too). */
  val lag: Long?,
  val enabled: Boolean,
  val created_at: String,
  val updated_at: String,
  val last_advanced_at: String?,
  /** Run by this process's consumer loop; only then are the last_poll/last_error fields ever set. */
  val in_process: Boolean,
  val last_poll_at: String?,
  val last_error: String?,
  val last_error_at: String?,
)

data class FeedzStatus(val now: String, val feeds: List<FeedStatus>, val cursors: List<CursorStatus>)

// ------------------------------------------------------------------------------------ jdbc

internal fun utc(i: Instant): LocalDateTime = LocalDateTime.ofInstant(i.truncatedTo(ChronoUnit.MILLIS), ZoneOffset.UTC)

/** DATETIME columns hold UTC; read as LocalDateTime so the driver applies no session time zone. */
internal fun ResultSet.instant(col: String): Instant? = getObject(col, LocalDateTime::class.java)?.toInstant(ZoneOffset.UTC)

private fun PreparedStatement.bindAll(args: Array<out Any?>) {
  args.forEachIndexed { i, a -> setObject(i + 1, a) }
}

internal fun Connection.exec(sql: String, vararg args: Any?): Int = prepareStatement(sql).use { it.bindAll(args); it.executeUpdate() }

internal fun <T> Connection.select(sql: String, vararg args: Any?, map: (ResultSet) -> T): List<T> =
  prepareStatement(sql).use { ps ->
    ps.bindAll(args)
    ps.executeQuery().use { rs ->
      val out = ArrayList<T>()
      while (rs.next()) out.add(map(rs))
      out
    }
  }
