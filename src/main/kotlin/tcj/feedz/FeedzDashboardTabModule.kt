package tcj.feedz

import misk.inject.KAbstractModule
import misk.web.dashboard.AdminDashboard
import misk.web.dashboard.AdminDashboardAccess
import misk.web.dashboard.DashboardModule

/**
 * Puts the feedz page inside misk's admin dashboard as the tab `/_admin/feedz/` (menu: Container Admin / Feeds).
 * For services that install misk-admin's `AdminDashboardModule`; set `FeedzConfig.admin_page = false` alongside,
 * since the standalone page would claim the same path.
 */
class FeedzDashboardTabModule : KAbstractModule() {
  override fun configure() {
    install(
      DashboardModule.createIFrameTab<AdminDashboard, AdminDashboardAccess>(
        slug = "feedz",
        urlPathPrefix = "/_admin/feedz/",
        iframePath = "/_feeds/ui",
        menuCategory = "Container Admin",
        menuLabel = "Feeds",
      )
    )
  }
}
