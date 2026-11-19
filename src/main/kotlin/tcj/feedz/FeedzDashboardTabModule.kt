package tcj.feedz

import jakarta.inject.Inject
import jakarta.inject.Singleton
import kotlinx.html.iframe
import misk.inject.KAbstractModule
import misk.web.Get
import misk.web.ResponseContentType
import misk.web.WebActionModule
import misk.web.actions.WebAction
import misk.web.dashboard.AdminDashboard
import misk.web.dashboard.AdminDashboardAccess
import misk.web.dashboard.DashboardModule
import misk.web.mediatype.MediaTypes
import misk.web.v2.DashboardPageLayout

/**
 * Puts the feedz page inside misk's admin dashboard as the tab `/_admin/feedz/` (menu: Container Admin / Feeds).
 * For services that install misk-admin's `AdminDashboardModule`; set `FeedzConfig.admin_page = false` alongside,
 * since the standalone page would claim the same path.
 *
 * The tab frames `/_feeds/ui`, so a host that forbids framing must allow that one page to be framed by itself.
 */
class FeedzDashboardTabModule : KAbstractModule() {
  override fun configure() {
    install(WebActionModule.create<FeedzDashboardTabAction>())
    install(
      DashboardModule.createHotwireTab<AdminDashboard, AdminDashboardAccess>(
        slug = "feedz",
        urlPathPrefix = FeedzDashboardTabAction.PATH,
        menuCategory = "Container Admin",
        menuLabel = "Feeds",
      )
    )
  }
}

/**
 * Not misk's `createIFrameTab`: that one probes the framed path at `http://localhost/` (port 80) from
 * the server before rendering and shows "Failed to load tab" above a tab that loaded fine.
 */
@Singleton
class FeedzDashboardTabAction @Inject constructor(private val layout: DashboardPageLayout) : WebAction {
  @Get(PATH) @ResponseContentType(MediaTypes.TEXT_HTML) @AdminDashboardAccess
  fun get(): String = layout.newBuilder().hotReload(false).build { _, _, _ -> iframe(classes = "h-full w-full") { src = "/_feeds/ui" } }

  companion object {
    const val PATH = "/_admin/feedz/"
  }
}
