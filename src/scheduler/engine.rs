use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Local, Utc};
use cron::Schedule;
use tokio::sync::{mpsc, Semaphore};
use tokio::task::JoinSet;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::db::{history_repo, task_repo, DbPool};
use crate::models::{RunStatus, Task, TaskStatus, TriggerType};
use crate::scheduler::executor::{self, ExecError};

const MAX_CONCURRENT_TASKS: usize = 32;
const TRANSIENT_RETRY_SECS: i64 = 30;
const SHUTDOWN_DRAIN_TIMEOUT_SECS: u64 = 30;

#[derive(Debug)]
pub enum SchedulerCommand {
    Reload,
    Pause,
    Resume,
    TriggerNow(Uuid),
    Shutdown,
}

struct ScheduleEntry {
    next_run: DateTime<Utc>,
    task_id: Uuid,
    generation: u64,
}

struct TaskCompletion {
    task_id: Uuid,
    next_run: Option<DateTime<Utc>>,
    is_manual: bool,
}

impl PartialEq for ScheduleEntry {
    fn eq(&self, other: &Self) -> bool {
        self.next_run == other.next_run
            && self.task_id == other.task_id
            && self.generation == other.generation
    }
}

impl Eq for ScheduleEntry {}

impl PartialOrd for ScheduleEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ScheduleEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.next_run
            .cmp(&other.next_run)
            .then(self.task_id.cmp(&other.task_id))
            .then(self.generation.cmp(&other.generation))
    }
}

pub struct SchedulerEngine {
    pool: DbPool,
    max_history: usize,
    default_timeout: u64,
    cmd_tx: mpsc::Sender<SchedulerCommand>,
    cmd_rx: mpsc::Receiver<SchedulerCommand>,
}

impl SchedulerEngine {
    pub fn new(pool: DbPool, max_history: usize, default_timeout: u64) -> Self {
        let (cmd_tx, cmd_rx) = mpsc::channel(64);
        Self {
            pool,
            max_history,
            default_timeout,
            cmd_tx,
            cmd_rx,
        }
    }

    pub fn command_sender(&self) -> mpsc::Sender<SchedulerCommand> {
        self.cmd_tx.clone()
    }

    pub async fn run(mut self) {
        info!("Scheduler engine starting");
        let mut heap: BinaryHeap<Reverse<ScheduleEntry>> = BinaryHeap::new();
        let mut scheduled: HashMap<Uuid, u64> = HashMap::new();
        let mut in_flight: HashSet<Uuid> = HashSet::new();
        let mut next_gen: u64 = 0;
        let mut paused = false;
        let (completion_tx, mut completion_rx) = mpsc::channel::<TaskCompletion>(256);
        let mut running_tasks: JoinSet<()> = JoinSet::new();
        let semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT_TASKS));

        self.load_tasks(&mut heap, &mut scheduled, &mut next_gen, &in_flight)
            .await;

        let mut cleanup_interval = tokio::time::interval(Duration::from_secs(3600));
        cleanup_interval.tick().await; // skip the immediate first tick

        loop {
            // Discard stale heap entries whose generation has been superseded
            while let Some(Reverse(top)) = heap.peek() {
                if scheduled.get(&top.task_id) == Some(&top.generation) {
                    break;
                }
                heap.pop();
            }

            let next_entry = heap.peek().map(|e| e.0.next_run);

            tokio::select! {
                biased;
                Some(cmd) = self.cmd_rx.recv() => {
                    match cmd {
                        SchedulerCommand::Reload => {
                            info!("Reloading all tasks");
                            heap.clear();
                            scheduled.clear();
                            self.load_tasks(&mut heap, &mut scheduled, &mut next_gen, &in_flight).await;
                        }
                        SchedulerCommand::Pause => {
                            paused = true;
                            info!("Scheduler paused");
                        }
                        SchedulerCommand::Resume => {
                            paused = false;
                            info!("Scheduler resumed");
                            heap.clear();
                            scheduled.clear();
                            self.load_tasks(&mut heap, &mut scheduled, &mut next_gen, &in_flight).await;
                        }
                        SchedulerCommand::TriggerNow(task_id) => {
                            let pool = self.pool.clone();
                            let tx = completion_tx.clone();
                            let default_timeout = self.default_timeout;
                            let sem = semaphore.clone();
                            running_tasks.spawn(async move {
                                if let Ok(_permit) = sem.acquire_owned().await {
                                    let comp = run_task(pool, task_id, true, default_timeout).await;
                                    let _ = tx.send(comp).await;
                                }
                            });
                        }
                        SchedulerCommand::Shutdown => {
                            info!("Scheduler shutting down");
                            break;
                        }
                    }
                }
                Some(completion) = completion_rx.recv() => {
                    if !completion.is_manual {
                        in_flight.remove(&completion.task_id);
                        if let Some(next) = completion.next_run {
                            schedule_entry(
                                &mut heap,
                                &mut scheduled,
                                &mut next_gen,
                                completion.task_id,
                                next,
                            );
                        }
                    }
                }
                Some(res) = running_tasks.join_next(), if !running_tasks.is_empty() => {
                    if let Err(e) = res {
                        error!("Spawned task panicked: {e}");
                    }
                }
                _ = async {
                    if let Some(next) = next_entry {
                        let duration = (next - Utc::now()).to_std().unwrap_or(Duration::ZERO);
                        tokio::time::sleep(duration).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                }, if !paused && next_entry.is_some() => {
                    if let Some(Reverse(entry)) = heap.pop() {
                        if scheduled.get(&entry.task_id) != Some(&entry.generation) {
                            continue;
                        }
                        if entry.next_run <= Utc::now() {
                            scheduled.remove(&entry.task_id);
                            in_flight.insert(entry.task_id);
                            let pool = self.pool.clone();
                            let tx = completion_tx.clone();
                            let default_timeout = self.default_timeout;
                            let sem = semaphore.clone();
                            let task_id = entry.task_id;
                            running_tasks.spawn(async move {
                                let comp = if let Ok(_permit) = sem.acquire_owned().await {
                                    run_task(pool, task_id, false, default_timeout).await
                                } else {
                                    transient_completion(task_id, false)
                                };
                                let _ = tx.send(comp).await;
                            });
                        } else {
                            heap.push(Reverse(entry));
                        }
                    }
                }
                _ = cleanup_interval.tick() => {
                    let pool = self.pool.clone();
                    let max = self.max_history;
                    running_tasks.spawn(async move {
                        match pool.get().await {
                            Ok(conn) => {
                                match conn.interact(move |c| {
                                    history_repo::cleanup_old_history(c, max)
                                }).await {
                                    Ok(Ok(deleted)) if deleted > 0 => {
                                        info!("Cleaned up {deleted} old history records");
                                    }
                                    Ok(Ok(_)) => {}
                                    Ok(Err(e)) => warn!("History cleanup error: {e}"),
                                    Err(e) => warn!("History cleanup DB interact error: {e:?}"),
                                }
                            }
                            Err(e) => warn!("History cleanup failed to get DB connection: {e}"),
                        }
                    });
                }
            }
        }

        // Drop completion_rx before awaiting running_tasks so finishing tasks never block on send.
        drop(completion_rx);
        if !running_tasks.is_empty() {
            info!("Waiting for {} running task(s) to finish...", running_tasks.len());
            if tokio::time::timeout(
                Duration::from_secs(SHUTDOWN_DRAIN_TIMEOUT_SECS),
                async {
                    while let Some(res) = running_tasks.join_next().await {
                        if let Err(e) = res {
                            error!("Running task panicked during shutdown: {e}");
                        }
                    }
                },
            )
            .await
            .is_err()
            {
                warn!("Shutdown drain timeout reached; aborting remaining running tasks");
                running_tasks.abort_all();
            }
        }
        info!("Scheduler engine stopped");
    }

    async fn load_tasks(
        &self,
        heap: &mut BinaryHeap<Reverse<ScheduleEntry>>,
        scheduled: &mut HashMap<Uuid, u64>,
        next_gen: &mut u64,
        in_flight: &HashSet<Uuid>,
    ) {
        let conn = match self.pool.get().await {
            Ok(c) => c,
            Err(e) => {
                error!("Failed to get DB connection: {e}");
                return;
            }
        };

        let skip = in_flight.clone();
        let updates = match conn
            .interact(move |c| {
                let tx = c.unchecked_transaction()?;
                let tasks = task_repo::get_all_enabled_tasks(&tx)?;
                let mut updates = Vec::new();
                for task in &tasks {
                    if skip.contains(&task.id) {
                        continue;
                    }
                    let next = task
                        .next_run_at
                        .filter(|t| *t > Utc::now())
                        .or_else(|| calculate_next_run_for_task(task));
                    if let Some(n) = next {
                        if task.next_run_at != Some(n) {
                            task_repo::update_task_run_info(
                                &tx,
                                task.id,
                                None,
                                Some(n),
                                None,
                                None,
                            )?;
                        }
                        updates.push((task.id, task.name.clone(), n));
                    }
                }
                tx.commit()?;
                Ok::<_, anyhow::Error>(updates)
            })
            .await
        {
            Ok(Ok(res)) => res,
            Ok(Err(e)) => {
                error!("Failed to load tasks: {e}");
                return;
            }
            Err(e) => {
                error!("DB interact error loading tasks: {e:?}");
                return;
            }
        };

        for (id, name, next) in updates {
            schedule_entry(heap, scheduled, next_gen, id, next);
            info!("Loaded task '{}' ({}), next run: {}", name, id, next);
        }
        info!("Loaded {} tasks into scheduler", scheduled.len());
    }
}

fn schedule_entry(
    heap: &mut BinaryHeap<Reverse<ScheduleEntry>>,
    scheduled: &mut HashMap<Uuid, u64>,
    next_gen: &mut u64,
    task_id: Uuid,
    next_run: DateTime<Utc>,
) {
    *next_gen += 1;
    let generation = *next_gen;
    scheduled.insert(task_id, generation);
    heap.push(Reverse(ScheduleEntry {
        next_run,
        task_id,
        generation,
    }));
}

fn transient_completion(task_id: Uuid, is_manual: bool) -> TaskCompletion {
    TaskCompletion {
        task_id,
        next_run: (!is_manual)
            .then(|| Utc::now() + chrono::Duration::seconds(TRANSIENT_RETRY_SECS)),
        is_manual,
    }
}

fn fallback_next_run(task: &Task, is_manual: bool) -> Option<DateTime<Utc>> {
    if is_manual || task.trigger_type == TriggerType::Once {
        None
    } else {
        calculate_next_run_for_task(task)
            .or_else(|| Some(Utc::now() + chrono::Duration::seconds(TRANSIENT_RETRY_SECS)))
    }
}

async fn run_task(
    pool: DbPool,
    task_id: Uuid,
    is_manual: bool,
    default_timeout: u64,
) -> TaskCompletion {
    let task = match pool.get().await {
        Ok(conn) => match conn.interact(move |c| task_repo::get_task(c, task_id)).await {
            Ok(Ok(Some(t))) => t,
            Ok(Ok(None)) => {
                warn!("Task {task_id} not found, skipping");
                return TaskCompletion {
                    task_id,
                    next_run: None,
                    is_manual,
                };
            }
            Ok(Err(e)) => {
                error!("Failed to get task {task_id}: {e}");
                return transient_completion(task_id, is_manual);
            }
            Err(e) => {
                error!("DB interact error getting task {task_id}: {e:?}");
                return transient_completion(task_id, is_manual);
            }
        },
        Err(e) => {
            error!("DB get failed: {e}");
            return transient_completion(task_id, is_manual);
        }
    };

    if !is_manual && (!task.enabled || task.status != TaskStatus::Active) {
        return TaskCompletion {
            task_id,
            next_run: None,
            is_manual,
        };
    }

    let task_name = task.name.clone();
    let max_retries = task.max_retries;
    info!("Executing task '{}' ({task_id})", task_name);

    let mut success = false;

    for attempt in 0..=max_retries {
        if attempt > 0 {
            info!(
                "Retrying task '{}' attempt {}/{}",
                task_name, attempt, max_retries
            );
        }

        let history_id = match pool.get().await {
            Ok(conn) => match conn
                .interact(move |c| {
                    history_repo::insert_history(c, task_id, RunStatus::Running, attempt)
                })
                .await
            {
                Ok(Ok(h)) => Some(h.id),
                Ok(Err(e)) => {
                    warn!("Failed to create history for task {task_id}: {e}");
                    None
                }
                Err(e) => {
                    warn!("DB interact error creating history for task {task_id}: {e:?}");
                    None
                }
            },
            Err(e) => {
                warn!("DB get failed creating history for task {task_id}: {e}");
                None
            }
        };

        let result = executor::execute_task(&task, default_timeout).await;

        let (run_status, exit_code, stdout, stderr, error_msg, attempt_ok) = match result {
            Ok(output) => {
                let failed = !output.success;
                let run_status = if failed {
                    RunStatus::Failed
                } else {
                    RunStatus::Success
                };
                let error_msg = if failed {
                    Some(match output.exit_code {
                        Some(code) => format!("Command exited with code {code}"),
                        None => "Command terminated by signal".to_string(),
                    })
                } else {
                    None
                };
                (
                    run_status,
                    output.exit_code,
                    output.stdout,
                    output.stderr,
                    error_msg,
                    !failed,
                )
            }
            Err(ExecError::Timeout(msg)) => {
                (RunStatus::Timeout, None, None, None, Some(msg), false)
            }
            Err(ExecError::Failed(msg)) => {
                (RunStatus::Failed, None, None, None, Some(msg), false)
            }
        };

        if let Some(hid) = history_id {
            match pool.get().await {
                Ok(conn) => {
                    let err_clone = error_msg.clone();
                    if let Err(e) = conn
                        .interact(move |c| {
                            history_repo::update_history_result(
                                c,
                                hid,
                                run_status,
                                exit_code,
                                stdout,
                                stderr,
                                err_clone,
                            )
                        })
                        .await
                    {
                        warn!("DB interact error updating history {hid}: {e:?}");
                    }
                }
                Err(e) => warn!("DB get failed updating history {hid}: {e}"),
            }
        }

        if attempt_ok {
            success = true;
            info!("Task '{}' completed successfully", task_name);
            break;
        }
        warn!(
            "Task '{}' failed: {}",
            task_name,
            error_msg.as_deref().unwrap_or("unknown error")
        );
    }

    // Update task run info and calculate next run atomically from latest DB state
    let last_run_status = if success { "success" } else { "failed" };
    let now = Utc::now();
    let next_run = match pool.get().await {
        Ok(conn) => {
            let res = conn
                .interact(move |c| {
                    if is_manual {
                        task_repo::update_task_run_info(
                            c,
                            task_id,
                            Some(now),
                            None,
                            None,
                            Some(last_run_status),
                        )?;
                        info!("Manual task '{}' completed", task_name);
                        return Ok::<_, anyhow::Error>(None);
                    }

                    let Some(latest) = task_repo::get_task(c, task_id)? else {
                        return Ok(None);
                    };

                    if !latest.enabled || latest.status != TaskStatus::Active {
                        task_repo::update_task_run_info(
                            c,
                            task_id,
                            Some(now),
                            None,
                            None,
                            Some(last_run_status),
                        )?;
                        return Ok(None);
                    }

                    if latest.trigger_type == TriggerType::Once {
                        let final_status = if success {
                            TaskStatus::Completed
                        } else {
                            TaskStatus::Failed
                        };
                        let status_label = final_status.as_str();
                        task_repo::finish_once_task(
                            c,
                            task_id,
                            final_status,
                            now,
                            last_run_status,
                        )?;
                        info!("One-time task '{}' finished ({})", task_name, status_label);
                        return Ok(None);
                    }

                    let next = calculate_next_run_for_task(&latest);
                    task_repo::update_task_run_info(
                        c,
                        task_id,
                        Some(now),
                        next,
                        None,
                        Some(last_run_status),
                    )?;
                    Ok(next)
                })
                .await;

            match res {
                Ok(Ok(next)) => next,
                Ok(Err(e)) => {
                    error!("Failed to update task {task_id} run info: {e}");
                    fallback_next_run(&task, is_manual)
                }
                Err(e) => {
                    error!("DB interact error updating task {task_id} run info: {e:?}");
                    fallback_next_run(&task, is_manual)
                }
            }
        }
        Err(e) => {
            error!("DB get failed updating task {task_id} run info: {e}");
            fallback_next_run(&task, is_manual)
        }
    };

    TaskCompletion {
        task_id,
        next_run,
        is_manual,
    }
}

fn calculate_next_run_for_task(task: &Task) -> Option<DateTime<Utc>> {
    match task.trigger_type {
        TriggerType::Cron => {
            let schedule = Schedule::from_str(&task.trigger_expr).ok()?;
            if task.cron_tz_mode == "local" {
                schedule.after(&Local::now()).next().map(|dt| dt.with_timezone(&Utc))
            } else {
                let tz: chrono_tz::Tz = task.cron_tz_mode.parse().unwrap_or(chrono_tz::UTC);
                let now = Utc::now().with_timezone(&tz);
                schedule.after(&now).next().map(|dt| dt.with_timezone(&Utc))
            }
        }
        TriggerType::Once => {
            let dt = DateTime::parse_from_rfc3339(&task.trigger_expr).ok()?;
            let dt_utc = dt.with_timezone(&Utc);
            if dt_utc > Utc::now() {
                Some(dt_utc)
            } else {
                None
            }
        }
        TriggerType::Interval => {
            let secs: u64 = task.trigger_expr.parse().ok()?;
            if secs == 0 {
                return None;
            }
            let secs_i64 = i64::try_from(secs).ok()?;
            let duration = chrono::Duration::try_seconds(secs_i64)?;
            let now = Utc::now();
            if task.interval_mode == "fixed_rate" {
                let base = task.next_run_at.unwrap_or(now);
                if base >= now {
                    return base.checked_add_signed(duration);
                }
                let elapsed = (now - base).num_seconds();
                let steps = (elapsed / secs_i64).checked_add(1)?;
                let total_secs = steps.checked_mul(secs_i64)?;
                let total_dur = chrono::Duration::try_seconds(total_secs)?;
                base.checked_add_signed(total_dur)
            } else {
                // fixed_delay: start counting from now
                now.checked_add_signed(duration)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::CommandConfig;
    use chrono::TimeZone;
    use chrono_tz::Asia::Shanghai;

    fn make_interval_task(expr: &str, mode: &str, next_run_at: Option<DateTime<Utc>>) -> Task {
        Task {
            id: Uuid::new_v4(),
            name: "t".to_string(),
            description: String::new(),
            trigger_type: TriggerType::Interval,
            trigger_expr: expr.to_string(),
            cron_tz_mode: "utc".to_string(),
            command_config: Some(CommandConfig {
                program: "true".to_string(),
                args: vec![],
                env: Default::default(),
                working_dir: None,
            }),
            webhook_config: None,
            status: TaskStatus::Active,
            enabled: true,
            created_at: Utc::now(),
            updated_at: Utc::now(),
            last_run_at: None,
            last_run_status: None,
            next_run_at,
            max_retries: 0,
            timeout_secs: None,
            interval_mode: mode.to_string(),
        }
    }

    #[test]
    fn test_cron_timezone_awareness() {
        // Verify that the cron crate properly handles timezones and does not just assume UTC.
        let schedule = Schedule::from_str("0 0 8 * * *").unwrap();
        // 14:00 CST on Jan 1st
        let now = Shanghai.with_ymd_and_hms(2023, 1, 1, 14, 0, 0).unwrap();

        let next = schedule.after(&now).next().unwrap();

        // The next occurrence should be 08:00 CST on Jan 2nd
        assert_eq!(
            next,
            Shanghai.with_ymd_and_hms(2023, 1, 2, 8, 0, 0).unwrap()
        );
    }

    #[test]
    fn test_calculate_next_run_interval_edge_cases() {
        assert!(calculate_next_run_for_task(&make_interval_task("0", "fixed_delay", None)).is_none());
        assert!(
            calculate_next_run_for_task(&make_interval_task(&u64::MAX.to_string(), "fixed_delay", None))
                .is_none()
        );

        // fixed_rate aligns in O(1) even from far in the past
        let base = Utc::now() - chrono::Duration::seconds(365 * 86400 + 25);
        let next = calculate_next_run_for_task(&make_interval_task("10", "fixed_rate", Some(base)))
            .unwrap();
        assert!(next > Utc::now());
        assert_eq!((next - base).num_seconds() % 10, 0);

        // fixed_delay advances from now
        let before = Utc::now();
        let next_delay =
            calculate_next_run_for_task(&make_interval_task("60", "fixed_delay", None)).unwrap();
        assert!(next_delay >= before + chrono::Duration::seconds(59));
    }

    #[test]
    fn test_calculate_next_run_once_past_is_none() {
        let mut t = make_interval_task("2020-01-01T00:00:00Z", "fixed_delay", None);
        t.trigger_type = TriggerType::Once;
        assert!(calculate_next_run_for_task(&t).is_none());
    }
}
