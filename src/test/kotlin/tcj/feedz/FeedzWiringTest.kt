package tcj.feedz

import com.google.inject.Module
import java.sql.Connection
import java.time.Clock
import javax.inject.Inject
import misk.inject.KAbstractModule
import misk.security.authz.AccessAnnotationEntry
import misk.testing.MiskTest
import misk.testing.MiskTestModule
import misk.web.dashboard.AdminDashboardAccess
import misk.web.dashboard.AdminDashboardModule
import misk.web.jetty.JettyService
import okhttp3.OkHttpClient
import okhttp3.Request
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test

class TestConfig : misk.config.Config

/** The background loop on, and the page mounted in misk's admin dashboard instead of standing alone. */
class DashboardTestModule : KAbstractModule() {
  override fun configure() {
    install(FeedzTestModule(FeedzConfig(tick_ms = 20, admin_page = false)))
    install(AdminDashboardModule(isDevelopment = true))
    install(misk.config.ConfigModule.create("feedz-test", TestConfig()))
    multibind<AccessAnnotationEntry>().toInstance(AccessAnnotationEntry<AdminDashboardAccess>(capabilities = listOf("admin")))
    install(FeedzDashboardTabModule())
  }
}

@MiskTest(startService = true)
class FeedzWiringTest {
  @MiskTestModule val module: Module = DashboardTestModule()

  @Inject lateinit var jetty: JettyService
  @Inject lateinit var db: FeedzDb
  @Inject lateinit var feedz: Feedz

  private val http = OkHttpClient()

  @BeforeEach
  fun setUp() {
    db.tx { c -> for (t in listOf("sequences", "feed_cursors", "widgets", "gadgets")) c.exec("DELETE FROM $t") }
    Sink.seen.clear()
    Sink.fail = false
  }

  private fun get(path: String, user: String?): Pair<Int, String> {
    val req = Request.Builder().url(jetty.httpServerUrl.resolve(path)!!)
    user?.let { req.header("X-User", it) }
    http.newCall(req.build()).execute().use { r -> return r.code to r.body.string() }
  }

  @Test
  fun `the loop publishes and feeds in-process consumers on its own`() {
    db.tx { c -> c.exec("INSERT INTO widgets (name) VALUES ('a'), ('b'), ('c')") }
    val deadline = System.nanoTime() + 10_000_000_000
    // The consumer sees a page before its cursor is committed: wait for the commit too, not just the callback.
    fun cursor() = feedz.status().cursors.singleOrNull { it.consumer == "sink" }
    while ((Sink.seen.size < 3 || cursor()?.token != "3" || cursor()?.lag != 0L) && System.nanoTime() < deadline) Thread.sleep(20)
    assertThat(Sink.seen).containsExactly("a", "b", "c")
    val cur = cursor()!!
    assertThat(cur.token).isEqualTo("3")
    assertThat(cur.lag).isEqualTo(0)
    assertThat(cur.last_poll_at).isNotNull()
  }

  @Test
  fun `the page is a tab of the admin dashboard`() {
    val (code, html) = get("/_admin/feedz/", "root")
    assertThat(code).isEqualTo(200)
    assertThat(html).contains("<iframe").contains("/_feeds/ui").contains("Feeds").doesNotContain("Failed to load tab")
    assertThat(get("/_admin/feedz/", null).first).describedAs("the dashboard's own access rule applies").isEqualTo(401)
    assertThat(get("/_feeds/ui", null).second).contains("<title>feedz</title>")
  }

  @Test
  fun `a missing table fails startup with the way out`() {
    val raw = object : FeedzDb {
      override fun <T> tx(block: (Connection) -> T): T = db.tx(block)
    }
    val registry = FeedRegistry(listOf(tableFeed("widgets"), tableFeed("no_such_table")))
    val broken = Feedz(raw, registry, FeedPublisher(raw, registry), CursorStore(raw, registry, Clock.systemUTC()), listOf(), Clock.systemUTC())
    assertThatThrownBy { broken.checkSchema() }
      .isInstanceOf(IllegalStateException::class.java)
      .hasMessageContaining("no_such_table")
      .hasMessageContaining("tcj/feedz/schema.sql")
    assertThatThrownBy { FeedRegistry(listOf(tableFeed("widgets"), tableFeed("widgets"))) }.hasMessageContaining("registered twice")
    assertThatThrownBy { tableFeed("x", table = "widgets; DROP TABLE widgets") }.hasMessageContaining("plain identifier")
  }
}
