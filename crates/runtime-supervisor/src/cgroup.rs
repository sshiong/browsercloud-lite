//! Delegated Linux cgroup v2 resource controls and process accounting.
use super::*;

impl RuntimeCgroup {
    const CPU_PERIOD_MICROS: u64 = 100_000;

    pub(super) fn prepare(config: &CgroupV2Config, spec: &RuntimeSpec) -> anyhow::Result<Self> {
        anyhow::ensure!(
            config.root.is_absolute(),
            "Runtime cgroup root must be absolute"
        );
        anyhow::ensure!(
            config.root.join("cgroup.controllers").is_file(),
            "Runtime cgroup root is not a delegated cgroup v2 subtree"
        );
        let controllers = fs::read_to_string(config.root.join("cgroup.controllers"))
            .context("failed to read delegated cgroup controllers")?;
        for required in ["cpu", "memory", "pids"] {
            anyhow::ensure!(
                controllers
                    .split_whitespace()
                    .any(|value| value == required),
                "delegated cgroup does not expose the {required} controller"
            );
        }
        let io_available = controllers.split_whitespace().any(|value| value == "io");
        let subtree_control = config.root.join("cgroup.subtree_control");
        fs::write(
            &subtree_control,
            if io_available {
                "+cpu +memory +pids +io"
            } else {
                "+cpu +memory +pids"
            },
        )
        .context("failed to enable delegated cgroup controllers")?;

        let path = config.root.join(&spec.session_id);
        fs::create_dir(&path).context("failed to create runtime cgroup")?;
        let result = (|| {
            let limits = &spec.resource_limits;
            let quota = u64::from(limits.cpu_millis)
                .saturating_mul(Self::CPU_PERIOD_MICROS)
                .div_ceil(1000);
            Self::write(
                &path,
                "cpu.max",
                format!("{quota} {}", Self::CPU_PERIOD_MICROS),
            )?;
            Self::write(
                &path,
                "memory.high",
                u64::from(limits.memory_request_mib)
                    .saturating_mul(1024 * 1024)
                    .to_string(),
            )?;
            Self::write(
                &path,
                "memory.max",
                u64::from(limits.memory_limit_mib)
                    .saturating_mul(1024 * 1024)
                    .to_string(),
            )?;
            let swap_max = path.join("memory.swap.max");
            if swap_max.exists() {
                fs::write(&swap_max, "0").context("failed to disable runtime swap")?;
            }
            Self::write(&path, "pids.max", limits.pid_limit.to_string())?;
            Self::write(
                &path,
                "cgroup.subtree_control",
                if io_available {
                    "+cpu +memory +pids +io".to_owned()
                } else {
                    "+cpu +memory +pids".to_owned()
                },
            )
            .context("failed to enable runtime child cgroup controllers")?;
            fs::create_dir(path.join("browser"))
                .context("failed to create Browser process cgroup")?;
            fs::create_dir(path.join("desktop"))
                .context("failed to create desktop process cgroup")?;
            fs::create_dir(path.join("extension"))
                .context("failed to create Extension process cgroup")?;
            fs::create_dir(path.join("media"))
                .context("failed to create Media Encoder process cgroup")?;
            Self::write(
                &path.join("extension"),
                "cpu.weight",
                limits.extension_cpu_weight.to_string(),
            )?;
            Self::write(
                &path.join("media"),
                "cpu.weight",
                Self::media_cpu_weight(limits.media_encoder_slots).to_string(),
            )?;
            Ok::<(), anyhow::Error>(())
        })();
        if let Err(error) = result {
            let _ = fs::remove_dir(path.join("browser"));
            let _ = fs::remove_dir(path.join("desktop"));
            let _ = fs::remove_dir(path.join("extension"));
            let _ = fs::remove_dir(path.join("media"));
            let _ = fs::remove_dir(&path);
            return Err(error);
        }
        Ok(Self {
            browser_path: Some(path.join("browser")),
            desktop_path: Some(path.join("desktop")),
            extension_path: Some(path.join("extension")),
            media_path: Some(path.join("media")),
            path,
        })
    }

    pub(super) fn media_cpu_weight(slots: u32) -> u32 {
        slots.saturating_mul(100).clamp(1, 10_000)
    }

    pub(super) fn write(path: &Path, setting: &str, value: String) -> anyhow::Result<()> {
        fs::write(path.join(setting), value)
            .with_context(|| format!("failed to enforce cgroup setting {setting}"))
    }

    pub(super) fn attach_to(path: &Path, pid: u32) -> anyhow::Result<()> {
        anyhow::ensure!(pid > 0, "cannot attach an invalid process to cgroup");
        Self::write(path, "cgroup.procs", pid.to_string())
            .context("failed to attach runtime process to cgroup")
    }

    pub(super) fn attach_browser(&self, pid: u32) -> anyhow::Result<()> {
        Self::attach_to(self.browser_path.as_deref().unwrap_or(&self.path), pid)
    }

    pub(super) fn attach_desktop(&self, pid: u32) -> anyhow::Result<()> {
        Self::attach_to(self.desktop_path.as_deref().unwrap_or(&self.path), pid)
    }

    pub(super) fn attach_media(&self, pid: u32) -> anyhow::Result<()> {
        Self::attach_to(self.media_path.as_deref().unwrap_or(&self.path), pid)
    }

    pub(super) fn memory_current_bytes(&self) -> Option<u64> {
        fs::read_to_string(self.path.join("memory.current"))
            .ok()?
            .trim()
            .parse()
            .ok()
    }

    pub(super) fn cumulative_cpu_usage_micros(&self) -> Option<u64> {
        fs::read_to_string(self.path.join("cpu.stat"))
            .ok()?
            .lines()
            .find_map(|line| {
                line.strip_prefix("usage_usec ")
                    .and_then(|value| value.trim().parse().ok())
            })
    }

    pub(super) fn memory_psi_some_avg10(&self) -> Option<f64> {
        fs::read_to_string(self.path.join("memory.pressure"))
            .ok()?
            .lines()
            .find(|line| line.starts_with("some "))?
            .split_whitespace()
            .find_map(|field| field.strip_prefix("avg10="))?
            .parse()
            .ok()
    }

    pub(super) fn memory_event_count(&self, event: &str) -> Option<u64> {
        fs::read_to_string(self.path.join("memory.events"))
            .ok()?
            .lines()
            .find_map(|line| {
                let mut fields = line.split_whitespace();
                (fields.next()? == event)
                    .then(|| fields.next()?.parse().ok())
                    .flatten()
            })
    }

    pub(super) fn process_count(&self) -> Option<u32> {
        fs::read_to_string(self.path.join("pids.current"))
            .ok()?
            .trim()
            .parse()
            .ok()
    }

    pub(super) fn cumulative_browser_io_bytes(&self) -> Option<u64> {
        let contents = fs::read_to_string(self.browser_path.as_ref()?.join("io.stat")).ok()?;
        let mut total = 0_u64;
        let mut saw_counter = false;
        for field in contents.split_whitespace() {
            let Some(value) = field
                .strip_prefix("rbytes=")
                .or_else(|| field.strip_prefix("wbytes="))
            else {
                continue;
            };
            let value = value.parse::<u64>().ok()?;
            total = total.saturating_add(value);
            saw_counter = true;
        }
        (saw_counter || contents.trim().is_empty()).then_some(total)
    }

    pub(super) fn extension_memory_bytes(&self) -> Option<u64> {
        fs::read_to_string(self.extension_path.as_ref()?.join("memory.current"))
            .ok()?
            .trim()
            .parse()
            .ok()
    }

    pub(super) fn cumulative_extension_cpu_usage_micros(&self) -> Option<u64> {
        fs::read_to_string(self.extension_path.as_ref()?.join("cpu.stat"))
            .ok()?
            .lines()
            .find_map(|line| {
                line.strip_prefix("usage_usec ")
                    .and_then(|value| value.trim().parse().ok())
            })
    }

    pub(super) fn cumulative_media_cpu_usage_micros(&self) -> Option<u64> {
        fs::read_to_string(self.media_path.as_ref()?.join("cpu.stat"))
            .ok()?
            .lines()
            .find_map(|line| {
                line.strip_prefix("usage_usec ")
                    .and_then(|value| value.trim().parse().ok())
            })
    }

    pub(super) fn classify_extension_processes(&self, proc_root: &Path) -> anyhow::Result<u32> {
        let Some(browser_path) = self.browser_path.as_ref() else {
            return Ok(0);
        };
        let Some(extension_path) = self.extension_path.as_ref() else {
            return Ok(0);
        };
        let processes = fs::read_to_string(browser_path.join("cgroup.procs"))
            .context("failed to read Browser cgroup processes")?;
        let mut moved = 0_u32;
        for pid in processes
            .lines()
            .filter_map(|line| line.trim().parse::<u32>().ok())
        {
            let command_line = match fs::read(proc_root.join(pid.to_string()).join("cmdline")) {
                Ok(value) => value,
                Err(error) if error.kind() == ErrorKind::NotFound => continue,
                Err(error) => return Err(error).context("failed to inspect Browser process"),
            };
            if command_line
                .split(|byte| *byte == 0)
                .any(|argument| argument == b"--extension-process")
            {
                Self::attach_to(extension_path, pid)?;
                moved = moved.saturating_add(1);
            }
        }
        Ok(moved)
    }

    pub(super) fn adjust(
        &self,
        previous: &RuntimeResourceLimits,
        next: &RuntimeResourceLimits,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            next.cpu_millis > 0
                && next.memory_request_mib > 0
                && next.memory_limit_mib >= next.memory_request_mib
                && next.pid_limit >= 32
                && next.tab_budget > 0
                && (1..=10_000).contains(&next.extension_cpu_weight)
                && next.media_encoder_slots <= 32,
            "runtime resource adjustment is invalid"
        );
        if next.memory_limit_mib < previous.memory_limit_mib {
            let current_mib = self
                .memory_current_bytes()
                .unwrap_or_default()
                .div_ceil(1024 * 1024);
            anyhow::ensure!(
                current_mib <= u64::from(next.memory_request_mib),
                "runtime memory usage exceeds requested scale-down target"
            );
        }
        if next.pid_limit < previous.pid_limit {
            let current = self.process_count().unwrap_or_default();
            anyhow::ensure!(
                current <= next.pid_limit,
                "runtime process count exceeds requested PID scale-down target"
            );
        }

        let apply = || -> anyhow::Result<()> {
            let cpu_quota = u64::from(next.cpu_millis)
                .saturating_mul(Self::CPU_PERIOD_MICROS)
                .div_ceil(1000);
            Self::write(
                &self.path,
                "cpu.max",
                format!("{cpu_quota} {}", Self::CPU_PERIOD_MICROS),
            )?;
            if next.memory_limit_mib >= previous.memory_limit_mib {
                Self::write(
                    &self.path,
                    "memory.max",
                    u64::from(next.memory_limit_mib)
                        .saturating_mul(1024 * 1024)
                        .to_string(),
                )?;
                Self::write(
                    &self.path,
                    "memory.high",
                    u64::from(next.memory_request_mib)
                        .saturating_mul(1024 * 1024)
                        .to_string(),
                )?;
            } else {
                Self::write(
                    &self.path,
                    "memory.high",
                    u64::from(next.memory_request_mib)
                        .saturating_mul(1024 * 1024)
                        .to_string(),
                )?;
                Self::write(
                    &self.path,
                    "memory.max",
                    u64::from(next.memory_limit_mib)
                        .saturating_mul(1024 * 1024)
                        .to_string(),
                )?;
            }
            Self::write(&self.path, "pids.max", next.pid_limit.to_string())?;
            Self::write(
                self.extension_path
                    .as_deref()
                    .ok_or_else(|| anyhow::anyhow!("Extension cgroup is unavailable"))?,
                "cpu.weight",
                next.extension_cpu_weight.to_string(),
            )?;
            Self::write(
                self.media_path
                    .as_deref()
                    .ok_or_else(|| anyhow::anyhow!("Media Encoder cgroup is unavailable"))?,
                "cpu.weight",
                Self::media_cpu_weight(next.media_encoder_slots).to_string(),
            )
        };
        if let Err(error) = apply() {
            let old_quota = u64::from(previous.cpu_millis)
                .saturating_mul(Self::CPU_PERIOD_MICROS)
                .div_ceil(1000);
            let _ = Self::write(
                &self.path,
                "cpu.max",
                format!("{old_quota} {}", Self::CPU_PERIOD_MICROS),
            );
            let _ = Self::write(
                &self.path,
                "memory.max",
                u64::from(previous.memory_limit_mib)
                    .saturating_mul(1024 * 1024)
                    .to_string(),
            );
            let _ = Self::write(
                &self.path,
                "memory.high",
                u64::from(previous.memory_request_mib)
                    .saturating_mul(1024 * 1024)
                    .to_string(),
            );
            let _ = Self::write(&self.path, "pids.max", previous.pid_limit.to_string());
            if let Some(path) = self.extension_path.as_deref() {
                let _ = Self::write(
                    path,
                    "cpu.weight",
                    previous.extension_cpu_weight.to_string(),
                );
            }
            if let Some(path) = self.media_path.as_deref() {
                let _ = Self::write(
                    path,
                    "cpu.weight",
                    Self::media_cpu_weight(previous.media_encoder_slots).to_string(),
                );
            }
            return Err(error.context("failed to adjust runtime cgroup; previous limits restored"));
        }
        Ok(())
    }

    pub(super) fn kill_all(&self) {
        let kill = self.path.join("cgroup.kill");
        if kill.exists() {
            if let Err(error) = fs::write(kill, "1") {
                tracing::warn!(cgroup = %self.path.display(), error = %error, "Failed to kill runtime cgroup");
            }
        }
    }

    pub(super) fn cleanup(&self) {
        for child in [
            &self.browser_path,
            &self.desktop_path,
            &self.extension_path,
            &self.media_path,
        ]
        .into_iter()
        .flatten()
        {
            match fs::remove_dir(child) {
                Ok(()) => {}
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                Err(error) => {
                    tracing::warn!(cgroup = %child.display(), error = %error, "Runtime child cgroup cleanup deferred")
                }
            }
        }
        match fs::remove_dir(&self.path) {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => {
                tracing::warn!(cgroup = %self.path.display(), error = %error, "Runtime cgroup cleanup deferred")
            }
        }
    }
}
