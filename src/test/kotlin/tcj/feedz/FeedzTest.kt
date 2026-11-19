package tcj.feedz

import com.google.inject.Module
import com.google.inject.multibindings.ProvidesIntoSet
import com.squareup.moshi.Moshi
import java.time.Duration
import java.time.Instant
import javax.inject.Inject
import javax.inject.Qualifier
import misk.MiskCaller
import misk.MiskTestingServiceModule
import misk.inject.KAbstractModule
import misk.jdbc.DataSourceConfig
import misk.jdbc.DataSourceType
import misk.jdbc.JdbcModule
import misk.scope.ActionScoped
import misk.security.authz.AccessControlModule
import misk.security.authz.MiskCallerAuthenticator
import misk.testing.MiskTest
import misk.testing.MiskTestModule
import misk.time.FakeClock
import misk.web.HttpCall
import misk.web.WebServerTestingModule
import misk.web.jetty.JettyService
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test

@Qualifier
@Target(AnnotationTarget.FIELD, AnnotationTarget.VALUE_PARAMETER, AnnotationTarget.FUNCTION)
annotation class TestDb

/** `X-User: name` is the caller; root also holds the admin capability. */
class HeaderAuthenticator @Inject constructor(private val call: ActionScoped<HttpCall>) : MiskCallerAuthenticator {
  override fun getAuthenticatedCaller(): MiskCaller? =
    call.get().requestHeaders["X-User"]?.let { MiskCaller(user = it, capabilities = if (it == "root") setOf("user", "admin") else setOf("user")) }
}

data class Gadget(val id: Long, val label: String, val feed_sync_id: Long?)

/** What the in-process consumer saw, and a switch to make it fail. */
object Sink {
  val seen: MutableList<String> = java.util.Collections.synchronizedList(mutableListOf())
  var fail = false
}

val TEST_DATA_SOURCE = DataSourceConfig(
  type = DataSourceType.MYSQL,
  host = "127.0.0.1",
  port = 3306,
  database = "misk_feedz_test",
  username = "root",
  password = "",
  migrations_resource = "classpath:/migrations",
)

class FeedzTestModule(private val config: FeedzConfig = FeedzConfig(tick_ms = 0)) : KAbstractModule() {
  override fun configure() {
    install(MiskTestingServiceModule())
    install(WebServerTestingModule())
    install(AccessControlModule())
    multibind<MiskCallerAuthenticator>().to<HeaderAuthenticator>()
    install(JdbcModule(TestDb::class, TEST_DATA_SOURCE))
    install(FeedzModule(TestDb::class, config, read = FeedzAccess(capabilities = listOf("user")), admin = FeedzAccess(capabilities = listOf("admin"))))

    multibind<FeedSource>().toInstance(tableFeed("widgets"))
    multibind<FeedConsumer>().toInstance(
      FeedConsumer("sink", "widgets", limit = 2) { page ->
        if (Sink.fail) error("sink is down")
        Sink.seen += page.map { (it as Map<*, *>)["name"] as String }
      }
    )
  }

  /** A feed with its own DTO and a filter parameter, built from an injected dependency. */
  @ProvidesIntoSet
  fun gadgets(db: FeedzDb): FeedSource = feedSource<Gadget>("gadgets", "gadgets", publishWhere = "shard >= 0", syncId = { it.feed_sync_id }) { q ->
    db.tx { c ->
      val like = q.params["label"]?.let { "AND label = ?" } ?: ""
      val args = listOfNotNull<Any>(q.after, q.params["label"]).toTypedArray()
      c.select("SELECT id, label, feed_sync_id FROM gadgets WHERE feed_sync_id > ? $like ${q.shardSql()} ORDER BY feed_sync_id LIMIT ${q.limit}", *args) {
        Gadget(it.getLong(1), it.getString(2), it.getLong(3))
      }
    }
  }
}

@MiskTest(startService = true)
class FeedzTest {
  @MiskTestModule val module: Module = FeedzTestModule()

  @Inject lateinit var jetty: JettyService
  @Inject lateinit var db: FeedzDb
  @Inject lateinit var feedz: Feedz
  @Inject lateinit var clock: FakeClock

  private val http = OkHttpClient()
  private val json = Moshi.Builder().build().adapter(Any::class.java)

  @BeforeEach
  fun setUp() {
    clock.setNow(Instant.parse("2026-11-18T12:00:00Z"))
    db.tx { c -> for (t in listOf("sequences", "feed_cursors", "widgets", "gadgets")) c.exec("DELETE FROM $t") }
    Sink.seen.clear()
    Sink.fail = false
  }

  class Res(val code: Int, val text: String, val body: Map<String, Any?>) {
    operator fun get(k: String): Any? = body[k]
    @Suppress("UNCHECKED_CAST") fun list(k: String) = body[k] as List<Map<String, Any?>>
    fun long(k: String) = (body[k] as Double).toLong()
  }

  @Suppress("UNCHECKED_CAST")
  private fun call(method: String, path: String, user: String? = "alice"): Res {
    val req = Request.Builder().url(jetty.httpServerUrl.resolve(path)!!).method(method, if (method == "GET") null else "".toRequestBody())
    user?.let { req.header("X-User", it) }
    http.newCall(req.build()).execute().use { r ->
      val text = r.body.string()
      return Res(r.code, text, if (text.startsWith("{")) json.fromJson(text) as Map<String, Any?> else mapOf())
    }
  }

  private fun get(path: String, user: String? = "alice") = call("GET", path, user)
  private fun post(path: String, user: String? = "root") = call("POST", path, user)
  private fun ok(r: Res): Res = r.also { assertThat(r.code).describedAs(r.text).isEqualTo(200) }

  private fun widget(name: String, shard: Int = 0) = db.tx { c -> c.exec("INSERT INTO widgets (name, shard) VALUES (?, ?)", name, shard) }
  private fun touch(name: String) = db.tx { c -> c.exec("UPDATE widgets SET feed_sync_id = NULL WHERE name = ?", name) }
  private fun names(r: Res) = r.list("entries").map { it["name"] }
  private fun cursor(consumer: String, shard: Int = 0) =
    ok(get("/_feeds/status")).list("cursors").first { it["consumer"] == consumer && (it["shard"] as Double).toInt() == shard }
  private fun feed(name: String) = ok(get("/_feeds/status")).list("feeds").first { it["feed"] == name }

  @Test
  fun `rows are published in order, republished on change, and paged statelessly`() {
    widget("a"); widget("b"); widget("c")
    assertThat(names(ok(get("/_feeds/fetch/widgets")))).isEmpty()
    assertThat(feed("widgets")["pending"]).isEqualTo(3.0)
    assertThat(ok(post("/_feeds/publish")).long("published")).isEqualTo(3)

    val p1 = ok(get("/_feeds/fetch/widgets?limit=2"))
    assertThat(names(p1)).containsExactly("a", "b")
    val p2 = ok(get("/_feeds/fetch/widgets?after=${p1.long("cursor")}"))
    assertThat(names(p2)).containsExactly("c")
    assertThat(ok(get("/_feeds/fetch/widgets?after=${p2.long("cursor")}")).long("cursor")).isEqualTo(p2.long("cursor"))

    touch("a")
    feedz.publisher.publishAll()
    val p3 = ok(get("/_feeds/fetch/widgets?after=${p2.long("cursor")}"))
    assertThat(names(p3)).containsExactly("a")
    assertThat(p3.long("cursor")).isEqualTo(4)
    assertThat(feed("widgets")["sequence"]).isEqualTo(4.0)

    assertThat(get("/_feeds/fetch/nope").code).isEqualTo(404)
    assertThat(get("/_feeds/fetch/nope").text).contains("have: ")
    assertThat(get("/_feeds/fetch/widgets?shard=1").code).isEqualTo(400)
    assertThat(post("/_feeds/publish?feed=nope").code).isEqualTo(404)
  }

  @Test
  fun `a paused feed holds its rows back until resumed or forced`() {
    widget("a")
    ok(post("/_feeds/widgets/pause"))
    assertThat(feedz.publisher.publishAll()).isEqualTo(0)
    assertThat(feed("widgets")).containsEntry("pending", 1.0).containsEntry("publishing_enabled", false)
    assertThat(ok(post("/_feeds/publish?feed=widgets")).long("published")).describedAs("the endpoint forces").isEqualTo(1)
    widget("b")
    ok(post("/_feeds/widgets/resume"))
    assertThat(feedz.publisher.publishAll("widgets")).isEqualTo(1)
  }

  @Test
  fun `a typed feed gets its filter parameters, and publishWhere holds rows back`() {
    db.tx { c ->
      c.exec("INSERT INTO gadgets (label, shard) VALUES ('x', 0), ('y', 1), ('x', 2), ('draft', -1)")
    }
    assertThat(feedz.publisher.publishAll("gadgets")).isEqualTo(3)
    assertThat(feed("gadgets")).containsEntry("pending", 0.0).containsEntry("held", 1.0).containsEntry("rows", 4.0)
    assertThat(ok(get("/_feeds/fetch/gadgets")).list("entries").map { it["label"] }).containsExactly("x", "y", "x")
    assertThat(ok(get("/_feeds/fetch/gadgets?label=x")).list("entries")).hasSize(2)
    val parts = (0 until 2).flatMap { ok(get("/_feeds/fetch/gadgets?shard=$it&shard_count=2")).list("entries") }
    assertThat(parts).hasSize(3)
    assertThat(ok(get("/_feeds/fetch/gadgets?shard=1&shard_count=2")).list("entries").map { it["label"] }).containsExactly("y")
  }

  @Test
  fun `a consumer's cursor moves only on commit, and only forward`() {
    widget("a"); widget("b"); widget("c")
    feedz.publisher.publishAll()

    val p1 = ok(get("/_feeds/fetch/widgets?consumer=indexer&limit=2"))
    assertThat(names(p1)).containsExactly("a", "b")
    assertThat(p1["consumer"]).isEqualTo("indexer")
    var cur = cursor("indexer")
    assertThat(cur).doesNotContainKey("token").containsEntry("lag", 3.0).containsEntry("enabled", true).doesNotContainKey("last_advanced_at")
    assertThat(cur["created_at"]).isEqualTo("2026-11-18T12:00:00Z")
    // Fetching again without committing returns the same page.
    assertThat(names(ok(get("/_feeds/fetch/widgets?consumer=indexer&limit=2")))).containsExactly("a", "b")

    clock.add(Duration.ofSeconds(30))
    assertThat(ok(post("/_feeds/widgets/cursors/indexer/commit?token=${p1.long("cursor")}", user = "alice"))["advanced"]).isEqualTo(true)
    cur = cursor("indexer")
    assertThat(cur).containsEntry("token", "2").containsEntry("lag", 1.0).containsEntry("last_advanced_at", "2026-11-18T12:00:30Z")
    assertThat(cur["updated_at"]).describedAs("a commit is not an operator change").isEqualTo("2026-11-18T12:00:00Z")

    clock.add(Duration.ofSeconds(30))
    assertThat(ok(post("/_feeds/widgets/cursors/indexer/commit?token=2", user = "alice"))["advanced"]).isEqualTo(false)
    assertThat(ok(post("/_feeds/widgets/cursors/indexer/commit?token=1", user = "alice"))["advanced"]).isEqualTo(false)
    assertThat(cursor("indexer")).containsEntry("token", "2").containsEntry("last_advanced_at", "2026-11-18T12:00:30Z")
    assertThat(post("/_feeds/widgets/cursors/indexer/commit?token=99", user = "alice").code).describedAs("past the head").isEqualTo(400)
    assertThat(post("/_feeds/widgets/cursors/nobody/commit?token=1", user = "alice").code).isEqualTo(404)
    assertThat(get("/_feeds/fetch/widgets?consumer=indexer&after=1").code).isEqualTo(400)

    assertThat(names(ok(get("/_feeds/fetch/widgets?consumer=indexer")))).containsExactly("c")
  }

  @Test
  fun `consumer names are stored decoded, however the client escaped the path`() {
    widget("a")
    feedz.publisher.publishAll()
    ok(get("/_feeds/fetch/widgets?consumer=worker%3Agray"))
    assertThat(ok(post("/_feeds/widgets/cursors/worker%3Agray/commit?token=1", "alice")).body["advanced"]).isEqualTo(true)
    assertThat(ok(post("/_feeds/widgets/cursors/worker:gray/disable")).body["changed"]).isEqualTo(1.0)
    assertThat(ok(get("/_feeds/status")).list("cursors").map { it["consumer"] }).containsExactly("worker:gray")
    assertThat(feedz.cursors.get("worker:gray", "widgets")!!.token).isEqualTo("1")
    assertThat(feedz.cursors.get("nobody", "widgets")).isNull()
  }

  @Test
  fun `turning a cursor off is told apart from it advancing`() {
    widget("a"); widget("b")
    feedz.publisher.publishAll()
    ok(get("/_feeds/fetch/widgets?consumer=indexer"))
    clock.add(Duration.ofSeconds(10))
    ok(post("/_feeds/widgets/cursors/indexer/commit?token=1", user = "alice"))

    clock.add(Duration.ofMinutes(5))
    assertThat(post("/_feeds/widgets/cursors/indexer/disable", user = "alice").code).describedAs("operator action").isEqualTo(403)
    assertThat(ok(post("/_feeds/widgets/cursors/indexer/disable")).long("changed")).isEqualTo(1)
    assertThat(ok(post("/_feeds/widgets/cursors/indexer/disable")).long("changed")).describedAs("already off").isEqualTo(0)
    assertThat(cursor("indexer")).containsEntry("enabled", false).containsEntry("updated_at", "2026-11-18T12:05:10Z").containsEntry("last_advanced_at", "2026-11-18T12:00:10Z")

    // Off is an explicit answer, never an empty page; and a late commit cannot move the cursor.
    val refused = get("/_feeds/fetch/widgets?consumer=indexer")
    assertThat(refused.code).isEqualTo(409)
    assertThat(refused.text).contains("disabled")
    assertThat(post("/_feeds/widgets/cursors/indexer/commit?token=2", user = "alice").code).isEqualTo(409)
    assertThat(cursor("indexer")["token"]).isEqualTo("1")

    // An operator rewind moves updated_at, and does not look like progress.
    clock.add(Duration.ofMinutes(1))
    ok(post("/_feeds/widgets/cursors/indexer/seek?token=0"))
    ok(post("/_feeds/widgets/cursors/indexer/enable"))
    assertThat(cursor("indexer")).containsEntry("enabled", true).doesNotContainKey("token").containsEntry("updated_at", "2026-11-18T12:06:10Z").containsEntry("last_advanced_at", "2026-11-18T12:00:10Z")
    assertThat(names(ok(get("/_feeds/fetch/widgets?consumer=indexer")))).containsExactly("a", "b")

    assertThat(post("/_feeds/widgets/cursors/nobody/disable").code).isEqualTo(404)
    assertThat(ok(call("DELETE", "/_feeds/widgets/cursors/indexer", "root")).long("changed")).isEqualTo(1)
    assertThat(ok(get("/_feeds/status")).list("cursors").filter { it["consumer"] == "indexer" }).isEmpty()
  }

  @Test
  fun `sharded cursors partition the feed, and a reshard restarts every shard at the lowest position`() {
    repeat(12) { widget("w$it", shard = it) }
    feedz.publisher.publishAll()

    val pages = (0 until 3).map { ok(get("/_feeds/fetch/widgets?consumer=fan&shard=$it&shard_count=3")) }
    assertThat(pages.flatMap(::names)).containsExactlyInAnyOrderElementsOf((0 until 12).map { "w$it" })
    assertThat(pages.map { names(it).size }).containsExactly(4, 4, 4)
    assertThat(get("/_feeds/fetch/widgets?consumer=fan&shard=0&shard_count=4").code).describedAs("shard_count is fixed until a reshard").isEqualTo(409)
    assertThat(get("/_feeds/fetch/widgets?consumer=fan").code).isEqualTo(409)
    assertThat(get("/_feeds/fetch/widgets?consumer=fan&shard=3&shard_count=3").code).isEqualTo(400)

    ok(post("/_feeds/widgets/cursors/fan/commit?shard=0&token=${pages[0].long("cursor")}", user = "alice"))
    ok(post("/_feeds/widgets/cursors/fan/commit?shard=1&token=5", user = "alice"))
    ok(post("/_feeds/widgets/cursors/fan/commit?shard=2&token=3", user = "alice"))
    ok(post("/_feeds/widgets/cursors/fan/disable?shard=1"))
    assertThat(cursor("fan", 1)["enabled"]).isEqualTo(false)
    assertThat(cursor("fan", 0)["enabled"]).isEqualTo(true)

    clock.add(Duration.ofHours(1))
    assertThat(ok(post("/_feeds/widgets/cursors/fan/reshard?shard_count=2")).long("changed")).isEqualTo(2)
    val after = ok(get("/_feeds/status")).list("cursors").filter { it["consumer"] == "fan" }
    assertThat(after.map { it["shard_count"] }).containsExactly(2.0, 2.0)
    assertThat(after.map { it["token"] }).containsExactly("3", "3")
    assertThat(after.map { it["enabled"] }).describedAs("one old shard was off").containsExactly(false, false)
    assertThat(after.map { it["updated_at"] }).containsOnly("2026-11-18T13:00:00Z")
    assertThat(after.map { it["created_at"] }).containsOnly("2026-11-18T12:00:00Z")
  }

  @Test
  fun `an in-process consumer is fed page by page and retries a failed page`() {
    widget("a"); widget("b"); widget("c")
    feedz.publisher.publishAll()

    Sink.fail = true
    assertThat(feedz.runConsumers()).isEqualTo(0)
    var cur = cursor("sink")
    assertThat(cur).containsEntry("in_process", true).doesNotContainKey("token").containsEntry("lag", 3.0).containsEntry("last_poll_at", "2026-11-18T12:00:00Z")
    assertThat(cur["last_error"] as String).contains("sink is down")

    clock.add(Duration.ofSeconds(5))
    Sink.fail = false
    assertThat(feedz.runConsumers()).isEqualTo(3)
    assertThat(Sink.seen).containsExactly("a", "b", "c")
    cur = cursor("sink")
    assertThat(cur).containsEntry("token", "3").containsEntry("lag", 0.0).doesNotContainKey("last_error")
      .containsEntry("last_error_at", "2026-11-18T12:00:00Z").containsEntry("last_advanced_at", "2026-11-18T12:00:05Z")

    // Switched off: it stops being fed, and says so through the table, not through an error.
    ok(post("/_feeds/widgets/cursors/sink/disable"))
    widget("d")
    feedz.publisher.publishAll()
    assertThat(feedz.runConsumers()).isEqualTo(0)
    assertThat(cursor("sink")).containsEntry("lag", 1.0).doesNotContainKey("last_error")
    ok(post("/_feeds/widgets/cursors/sink/enable"))
    assertThat(feedz.runConsumers()).isEqualTo(1)
    assertThat(Sink.seen).containsExactly("a", "b", "c", "d")
  }

  @Test
  fun `endpoints are closed to strangers and operator actions to non-admins`() {
    assertThat(get("/_feeds/status", user = null).code).isEqualTo(401)
    assertThat(get("/_feeds/fetch/widgets", user = null).code).isEqualTo(401)
    assertThat(post("/_feeds/publish", user = "alice").code).isEqualTo(403)
    assertThat(post("/_feeds/widgets/pause", user = "alice").code).isEqualTo(403)
    assertThat(call("DELETE", "/_feeds/widgets/cursors/x", "alice").code).isEqualTo(403)

    // The page itself is static markup; its data comes from the calls above.
    val page = get("/_admin/feedz/", user = null)
    assertThat(page.code).isEqualTo(200)
    assertThat(page.text).contains("<title>feedz</title>").contains("/_feeds/status")
    assertThat(get("/_feeds/ui", user = null).text).isEqualTo(page.text)
  }

  @Test
  fun `the shipped schema is what these tests migrate with`() {
    val shipped = javaClass.getResource("/tcj/feedz/schema.sql")!!.readText()
      .lines().filterNot { it.startsWith("--") }.joinToString("\n").split(";").map { it.trim() }.filter { it.isNotEmpty() }
    val migrated = listOf("v001__sequences.sql", "v002__feed_cursors.sql").map { javaClass.getResource("/migrations/$it")!!.readText().trim() }
    assertThat(shipped).isEqualTo(migrated)
  }
}
