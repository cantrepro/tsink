use super::planning::StartupPlan;
use super::*;

pub(super) struct StartupWalOpenPhase;

impl StartupWalOpenPhase {
    pub(super) fn open(
        builder: &Config,
        plan: &StartupPlan,
        replay_highwater: WalHighWatermark,
    ) -> Result<Option<FramedWal>> {
        let Some(wal_path) = plan.paths().wal_path.clone() else {
            return Ok(None);
        };

        if plan.wal_enabled() {
            let wal = FramedWal::open_with_buffer_size(
                wal_path,
                builder.wal_sync_mode(),
                builder.wal_buffer_size(),
            )?;
            wal.ensure_min_highwater(replay_highwater)?;
            Ok(Some(wal))
        } else {
            Ok(None)
        }
    }
}
