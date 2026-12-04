use std::collections::HashSet;
use std::time::Duration;

use anyhow::Result;
use rustix::fs::statvfs;
use telemetry_proto::v1::{DiskUsage, MetricSample};
use tracing::warn;

use super::{Collector, read};

/// Variable 5: espacio ocupado por partición.
pub struct DiskCollector {
    /// Puntos de montaje de la configuración; vacío: se detectan en cada lectura.
    mounts: Vec<String>,
}

impl DiskCollector {
    pub fn new(mounts: Vec<String>) -> Self {
        Self { mounts }
    }
}

impl Collector for DiskCollector {
    fn name(&self) -> &'static str {
        "disk"
    }

    fn period(&self) -> Duration {
        Duration::from_secs(60)
    }

    fn collect(&mut self, sample: &mut MetricSample) -> Result<()> {
        let detected;
        let mounts = if self.mounts.is_empty() {
            detected = device_mounts(&read("/proc/self/mounts")?);
            &detected
        } else {
            &self.mounts
        };
        for mount in mounts {
            match statvfs(mount.as_str()) {
                // Igual que `df`: los bloques reservados para root no cuentan como ocupados.
                Ok(fs) => sample.disks.push(DiskUsage {
                    mount_point: mount.clone(),
                    used_bytes: fs.f_blocks.saturating_sub(fs.f_bfree) * fs.f_frsize,
                    total_bytes: fs.f_blocks * fs.f_frsize,
                }),
                Err(error) => warn!(mount, %error, "cannot read disk usage"),
            }
        }
        Ok(())
    }
}

/// Un punto de montaje por dispositivo: se omiten los sistemas virtuales, los snaps (loop) y los bind mounts.
fn device_mounts(mounts: &str) -> Vec<String> {
    let mut devices = HashSet::new();
    mounts
        .lines()
        .filter_map(|line| {
            let mut fields = line.split(' ');
            let (device, mount) = (fields.next()?, fields.next()?);
            let is_disk = device.starts_with("/dev/") && !device.starts_with("/dev/loop");
            (is_disk && devices.insert(device)).then(|| unescape(mount))
        })
        .collect()
}

/// El núcleo escribe espacios y tabuladores de las rutas como \040 y \011.
fn unescape(path: &str) -> String {
    let bytes = path.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let octal = (bytes[i] == b'\\')
            .then(|| path.get(i + 1..i + 4))
            .flatten()
            .and_then(|digits| u8::from_str_radix(digits, 8).ok());
        match octal {
            Some(byte) => {
                out.push(byte);
                i += 4;
            }
            None => {
                out.push(bytes[i]);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_one_mount_per_real_device() {
        let mounts = "\
proc /proc proc rw 0 0
/dev/nvme0n1p2 / ext4 rw 0 0
tmpfs /run tmpfs rw 0 0
/dev/loop3 /snap/core/1 squashfs ro 0 0
/dev/nvme0n1p1 /boot/efi vfat rw 0 0
/dev/nvme0n1p2 /var/lib/docker ext4 rw 0 0
/dev/sdb1 /mnt/My\\040Disk\\011ñ ext4 rw 0 0
";
        assert_eq!(device_mounts(mounts), ["/", "/boot/efi", "/mnt/My Disk\tñ"]);
    }

    #[test]
    fn reads_the_configured_mounts_and_skips_the_missing_ones() {
        let mut collector = DiskCollector::new(vec!["/".into(), "/does/not/exist".into()]);
        let mut sample = MetricSample::default();
        collector.collect(&mut sample).unwrap();
        assert_eq!(sample.disks.len(), 1);
        let disk = &sample.disks[0];
        assert_eq!(disk.mount_point, "/");
        assert!(0 < disk.used_bytes && disk.used_bytes <= disk.total_bytes);
    }
}
