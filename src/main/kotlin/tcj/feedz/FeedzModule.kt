package tcj.feedz

import com.google.common.util.concurrent.AbstractIdleService
import com.google.inject.Key
import com.google.inject.Provides
import java.sql.Connection
import java.time.Clock
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit
import javax.inject.Inject
import javax.inject.Singleton
import kotlin.reflect.KClass
import misk.ServiceModule
import misk.exceptions.WebActionException
import misk.inject.KAbstractModule
import misk.jdbc.SchemaMigratorService
import misk.jdbc.Transacter
import misk.logging.getLogger
import misk.scope.ActionScoped
import misk.security.authz.AccessAnnotationEntry
import misk.security.authz.Unauthenticated
import misk.web.Delete
import misk.web.Get
import misk.web.HttpCall
import misk.web.PathParam
import misk.web.Post
import misk.web.QueryParam
import misk.web.ResponseContentType
import misk.web.WebActionModule
import misk.web.actions.WebAction
import misk.web.mediatype.MediaTypes

/** Settings a service can put in its YAML and hand to [FeedzModule]. */
data class FeedzConfig(
  /** Period of the background loop: publish every feed, then run the in-process consumers. 0 = no loop (the host, or a test, calls them). */
  val tick_ms: Long = 500,
  val publish_batch: Int = 500,
  /** false = the service serves `/_feeds/fetch/{feed}` itself (e.g. to scope a page to the caller) on top of [Feedz.fetch]. */
  val fetch_endpoint: Boolean = true,
  /** Serve the admin page at `/_admin/feedz/`. Turn off when [FeedzDashboardTabModule] puts it inside misk's admin dashboard. */
  val admin_page: Boolean = true,
)

/** Who may call a group of endpoints, in misk's terms (see `AccessAnnotationEntry`). */
data class FeedzAccess(
  val capabilities: List<String> = listOf(),
  val services: List<String> = listOf(),
  val allowAnyUser: Boolean = false,
  val allowAnyService: Boolean = false,
)

/** Fetch, status, and a consumer's own commit. */
@Retention(AnnotationRetention.RUNTIME)
@Target(AnnotationTarget.FUNCTION)
annotation class FeedzReadAccess

/** Publish, pause/resume, and every operator action on a cursor. */
@Retention(AnnotationRetention.RUNTIME)
@Target(AnnotationTarget.FUNCTION)
annotation class FeedzAdminAccess

/**
 * Feeds for a misk service whose database is bound under [qualifier] (a `JdbcModule`'s `Transacter`).
 * The host adds feeds and in-process consumers by multibinding:
 * ```
 * install(FeedzModule(AppDb::class, config.feedz, read = FeedzAccess(capabilities = listOf("user")), admin = FeedzAccess(capabilities = listOf("admin"))))
 * multibind<FeedSource>().toInstance(tableFeed("widgets"))
 * ```
 * and needs misk's `AccessControlModule` plus the tables in `tcj/feedz/schema.sql`.
 */
class FeedzModule(
  private val qualifier: KClass<out Annotation>,
  private val config: FeedzConfig = FeedzConfig(),
  private val read: FeedzAccess,
  private val admin: FeedzAccess,
) : KAbstractModule() {
  override fun configure() {
    bind<FeedzConfig>().toInstance(config)
    newMultibinder<FeedSource>()
    newMultibinder<FeedConsumer>()

    val transacter = getProvider(Key.get(Transacter::class.java, qualifier.java))
    bind<FeedzDb>().toProvider(com.google.inject.Provider { TransacterDb(transacter.get()) }).`in`(com.google.inject.Singleton::class.java)

    multibind<AccessAnnotationEntry>().toInstance(read.entry(FeedzReadAccess::class))
    multibind<AccessAnnotationEntry>().toInstance(admin.entry(FeedzAdminAccess::class))

    install(ServiceModule<FeedzService>().dependsOn<SchemaMigratorService>(qualifier))
    install(WebActionModule.create<FeedzActions>())
    install(WebActionModule.create<FeedzPageAction>())
    if (config.fetch_endpoint) install(WebActionModule.create<FeedzFetchAction>())
    if (config.admin_page) install(WebActionModule.create<FeedzAdminPageAction>())
  }

  @Provides @Singleton fun registry(sources: Set<@JvmSuppressWildcards FeedSource>) = FeedRegistry(sources)

  @Provides @Singleton fun publisher(db: FeedzDb, registry: FeedRegistry) = FeedPublisher(db, registry, config.publish_batch)

  @Provides @Singleton fun cursors(db: FeedzDb, registry: FeedRegistry, clock: Clock) = CursorStore(db, registry, clock)

  @Provides @Singleton
  fun feedz(db: FeedzDb, registry: FeedRegistry, publisher: FeedPublisher, cursors: CursorStore, consumers: Set<@JvmSuppressWildcards FeedConsumer>, clock: Clock) =
    Feedz(db, registry, publisher, cursors, consumers, clock)

  private fun FeedzAccess.entry(annotation: KClass<out Annotation>) = AccessAnnotationEntry(annotation, services, capabilities, allowAnyService, allowAnyUser)
}

private class TransacterDb(private val transacter: Transacter) : FeedzDb {
  override fun <T> tx(block: (Connection) -> T): T = transacter.transactionWithSession { s -> s.useConnection { c -> block(c) } }
}

/** Checks the schema at startup, then runs the loop: publish, then in-process consumers. Single thread, self-rescheduling. */
@Singleton
class FeedzService @Inject constructor(private val feedz: Feedz, private val config: FeedzConfig) : AbstractIdleService() {
  private var executor: ScheduledExecutorService? = null

  override fun startUp() {
    feedz.checkSchema()
    if (config.tick_ms <= 0) return
    executor = Executors.newSingleThreadScheduledExecutor { r -> Thread(r, "feedz").apply { isDaemon = true } }.also {
      it.scheduleWithFixedDelay(::tick, config.tick_ms, config.tick_ms, TimeUnit.MILLISECONDS)
    }
  }

  override fun shutDown() {
    executor?.shutdownNow()
  }

  private fun tick() {
    try { feedz.publisher.publishAll() } catch (e: Exception) { logger.error(e) { "feed publish failed; will retry" } }
    try { feedz.runConsumers() } catch (e: Exception) { logger.error(e) { "feed consumers failed; will retry" } }
  }

  companion object {
    private val logger = getLogger<FeedzService>()
  }
}

data class Published(val published: Int)
data class Changed(val changed: Int)
data class Committed(val advanced: Boolean)
data class Cursors(val cursors: List<CursorStatus>)

private const val JSON = MediaTypes.APPLICATION_JSON

/** The library's errors carry their own status and say why; misk's stock 4xx exceptions reply with a bare word. */
private inline fun <T> web(block: () -> T): T = try {
  block()
} catch (e: FeedzException) {
  throw WebActionException(e.status, e.message ?: "error", e.message ?: "error")
}

/** misk hands path parameters over still percent-encoded; names are stored decoded ("worker:gray", not "worker%3Agray"). */
private fun String.pathDecoded(): String = try {
  java.net.URLDecoder.decode(replace("+", "%2B"), Charsets.UTF_8)
} catch (e: IllegalArgumentException) {
  badRequest("bad percent-encoding in path")
}

class FeedzFetchAction @Inject constructor(private val feedz: Feedz, private val call: ActionScoped<HttpCall>) : WebAction {
  /**
   * `GET /_feeds/fetch/{feed}?after=<cursor>&limit=100[&shard=0&shard_count=4]`: stateless, the caller keeps its position.
   * `GET /_feeds/fetch/{feed}?consumer=<name>[&shard=0&shard_count=4]`: from the consumer's server-side cursor; commit the page's `cursor` afterwards.
   * Any other query parameter reaches the feed's fetch as a filter.
   */
  @Get("/_feeds/fetch/{feed}") @FeedzReadAccess @ResponseContentType(JSON)
  fun fetch(@PathParam("feed") feedPath: String, @QueryParam after: Long?, @QueryParam limit: Int?, @QueryParam shard: Int?, @QueryParam shard_count: Int?, @QueryParam consumer: String?): FeedPage = web { val feed = feedPath.pathDecoded();
    val url = call.get().url
    val params = url.queryParameterNames.filter { it !in RESERVED }.associateWith { url.queryParameter(it) ?: "" }
    if (consumer == null) return@web feedz.fetch(feed, after ?: 0, limit ?: 100, shard, shard_count, params)
    if (after != null) badRequest("after and consumer are exclusive: a consumer's position is its cursor")
    if ((shard == null) != (shard_count == null)) badRequest("shard and shard_count go together")
    feedz.fetchFor(consumer, feed, limit ?: 100, shard ?: 0, shard_count ?: 1, params)
  }

  private companion object {
    val RESERVED = setOf("after", "limit", "shard", "shard_count", "consumer")
  }
}

class FeedzActions @Inject constructor(private val feedz: Feedz) : WebAction {
  @Get("/_feeds/status") @FeedzReadAccess @ResponseContentType(JSON)
  fun status(): FeedzStatus = web { feedz.status() }

  @Post("/_feeds/publish") @FeedzAdminAccess @ResponseContentType(JSON)
  fun publish(@QueryParam feed: String?): Published = web { Published(feedz.publisher.publishAll(feed, force = true)) }

  @Post("/_feeds/{feed}/pause") @FeedzAdminAccess @ResponseContentType(JSON)
  fun pause(@PathParam("feed") feedPath: String): Changed = web { val feed = feedPath.pathDecoded(); feedz.publisher.setEnabled(feed, false); Changed(1) }

  @Post("/_feeds/{feed}/resume") @FeedzAdminAccess @ResponseContentType(JSON)
  fun resume(@PathParam("feed") feedPath: String): Changed = web { val feed = feedPath.pathDecoded(); feedz.publisher.setEnabled(feed, true); Changed(1) }

  /** A consumer records that it has processed everything up to `token` (the `cursor` of the page it fetched). */
  @Post("/_feeds/{feed}/cursors/{consumer}/commit") @FeedzReadAccess @ResponseContentType(JSON)
  fun commit(@PathParam("feed") feedPath: String, @PathParam("consumer") consumerPath: String, @QueryParam token: Long?, @QueryParam shard: Int?): Committed = web { val feed = feedPath.pathDecoded(); val consumer = consumerPath.pathDecoded();
    Committed(feedz.cursors.commit(consumer, feed, shard ?: 0, token ?: badRequest("token is required")))
  }

  @Post("/_feeds/{feed}/cursors/{consumer}/enable") @FeedzAdminAccess @ResponseContentType(JSON)
  fun enable(@PathParam("feed") feedPath: String, @PathParam("consumer") consumerPath: String, @QueryParam shard: Int?): Changed = web { val feed = feedPath.pathDecoded(); val consumer = consumerPath.pathDecoded(); Changed(feedz.cursors.setEnabled(consumer, feed, shard, true)) }

  @Post("/_feeds/{feed}/cursors/{consumer}/disable") @FeedzAdminAccess @ResponseContentType(JSON)
  fun disable(@PathParam("feed") feedPath: String, @PathParam("consumer") consumerPath: String, @QueryParam shard: Int?): Changed = web { val feed = feedPath.pathDecoded(); val consumer = consumerPath.pathDecoded(); Changed(feedz.cursors.setEnabled(consumer, feed, shard, false)) }

  /** Operator rewind or skip-ahead; no `token` (or 0) = from the start. */
  @Post("/_feeds/{feed}/cursors/{consumer}/seek") @FeedzAdminAccess @ResponseContentType(JSON)
  fun seek(@PathParam("feed") feedPath: String, @PathParam("consumer") consumerPath: String, @QueryParam token: Long?, @QueryParam shard: Int?): Changed = web { val feed = feedPath.pathDecoded(); val consumer = consumerPath.pathDecoded(); Changed(feedz.cursors.seek(consumer, feed, shard, token)) }

  @Post("/_feeds/{feed}/cursors/{consumer}/reshard") @FeedzAdminAccess @ResponseContentType(JSON)
  fun reshard(@PathParam("feed") feedPath: String, @PathParam("consumer") consumerPath: String, @QueryParam shard_count: Int?): Changed = web { val feed = feedPath.pathDecoded(); val consumer = consumerPath.pathDecoded();
    Changed(feedz.cursors.reshard(consumer, feed, shard_count ?: badRequest("shard_count is required")).size)
  }

  @Delete("/_feeds/{feed}/cursors/{consumer}") @FeedzAdminAccess @ResponseContentType(JSON)
  fun delete(@PathParam("feed") feedPath: String, @PathParam("consumer") consumerPath: String): Changed = web { val feed = feedPath.pathDecoded(); val consumer = consumerPath.pathDecoded(); Changed(feedz.cursors.delete(consumer, feed)) }
}

private val PAGE: String by lazy {
  FeedzPageAction::class.java.getResourceAsStream("/tcj/feedz/admin.html")!!.use { it.readBytes().toString(Charsets.UTF_8) }
}

/** The admin page's markup. It holds no data: everything on it comes from the authenticated `/_feeds/` calls it makes. */
class FeedzPageAction @Inject constructor() : WebAction {
  @Get("/_feeds/ui") @Unauthenticated @ResponseContentType(MediaTypes.TEXT_HTML)
  fun page(): String = PAGE
}

class FeedzAdminPageAction @Inject constructor() : WebAction {
  @Get("/_admin/feedz/") @Unauthenticated @ResponseContentType(MediaTypes.TEXT_HTML)
  fun page(): String = PAGE
}
