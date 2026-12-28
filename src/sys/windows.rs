//! Windows implementation: a [Job Object] with kill-on-close.
//!
//! [Job Object]: https://learn.microsoft.com/windows/win32/procthread/job-objects

use std::io;
use std::time::Duration;

use tokio::process::{Child, Command};
// The process-creation `FILETIME` is both the `stats` identity anchor and the
// `process-control` member-snapshot start time, so it (and `GetProcessTimes`
// below) is needed under either feature.
#[cfg(any(feature = "stats", feature = "process-control"))]
use windows_sys::Win32::Foundation::FILETIME;
use windows_sys::Win32::Foundation::{CloseHandle, HANDLE, HWND, INVALID_HANDLE_VALUE, LPARAM};
#[cfg(feature = "process-control")]
use windows_sys::Win32::Foundation::{
    ERROR_ACCESS_DENIED, ERROR_INVALID_PARAMETER, ERROR_MORE_DATA, STATUS_NO_MORE_ENTRIES,
    WAIT_OBJECT_0,
};
use windows_sys::Win32::Foundation::{ERROR_NO_MORE_FILES, GetLastError};
use windows_sys::Win32::System::Console::{CTRL_BREAK_EVENT, GenerateConsoleCtrlEvent};
use windows_sys::Win32::System::Diagnostics::ToolHelp::{
    CreateToolhelp32Snapshot, TH32CS_SNAPTHREAD, THREADENTRY32, Thread32First, Thread32Next,
};
// System-wide process snapshot for `members_info`'s per-member ppid + image name
// (no per-pid Win32 API yields the parent pid without ntdll).
#[cfg(feature = "process-control")]
use windows_sys::Win32::System::Diagnostics::ToolHelp::{
    PROCESSENTRY32W, Process32FirstW, Process32NextW, TH32CS_SNAPPROCESS,
};
// Ungated: the opt-in console-CTRL graceful teardown is compiled on every
// Windows feature config, and its drain check (`QueryInformationJobObject` on
// the accounting info) and per-leader recycle guard (`IsProcessInJob`) can't be
// gated behind `process-control`/`stats`.
use windows_sys::Win32::System::JobObjects::IsProcessInJob;
use windows_sys::Win32::System::JobObjects::QueryInformationJobObject;
use windows_sys::Win32::System::JobObjects::{
    AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
    JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JOBOBJECTINFOCLASS, JobObjectExtendedLimitInformation,
    JobObjectGroupInformationEx, SetInformationJobObject, TerminateJobObject,
};
#[cfg(feature = "limits")]
use windows_sys::Win32::System::JobObjects::{
    JOB_OBJECT_CPU_RATE_CONTROL_ENABLE, JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP,
    JOB_OBJECT_LIMIT_ACTIVE_PROCESS, JOB_OBJECT_LIMIT_JOB_MEMORY,
    JOBOBJECT_ASSOCIATE_COMPLETION_PORT, JOBOBJECT_CPU_RATE_CONTROL_INFORMATION,
    JobObjectAssociateCompletionPortInformation, JobObjectCpuRateControlInformation,
};
use windows_sys::Win32::System::JobObjects::{
    JOBOBJECT_BASIC_ACCOUNTING_INFORMATION, JobObjectBasicAccountingInformation,
};
// The accounting block *plus* the job's `IO_COUNTERS`, in one query — the whole-tree
// I/O byte counters `stats` reports. The un-gated drain check below keeps the plain
// `Basic` class: it needs the active-process count only.
#[cfg(feature = "stats")]
use windows_sys::Win32::System::JobObjects::{
    JOBOBJECT_BASIC_AND_IO_ACCOUNTING_INFORMATION, JobObjectBasicAndIoAccountingInformation,
};
#[cfg(feature = "process-control")]
use windows_sys::Win32::System::JobObjects::{
    JOBOBJECT_BASIC_PROCESS_ID_LIST, JobObjectBasicProcessIdList,
};
// Runtime resolution of `ntdll!NtGetNextThread`, the per-process thread walk that
// replaces the system-wide ToolHelp snapshot on the spawn path (see
// `resume_process_threads`). Resolved rather than link-imported so a host without
// the export degrades to the snapshot instead of failing to start.
use windows_sys::Win32::System::LibraryLoader::{GetModuleHandleW, GetProcAddress};
#[cfg(feature = "stats")]
use windows_sys::Win32::System::ProcessStatus::{K32GetProcessMemoryInfo, PROCESS_MEMORY_COUNTERS};
use windows_sys::Win32::System::SystemInformation::GROUP_AFFINITY;
#[cfg(feature = "limits")]
use windows_sys::Win32::System::SystemServices::{
    JOB_OBJECT_MSG_ACTIVE_PROCESS_LIMIT, JOB_OBJECT_MSG_JOB_MEMORY_LIMIT,
};
#[cfg(any(feature = "stats", feature = "process-control"))]
use windows_sys::Win32::System::Threading::GetProcessTimes;
#[cfg(feature = "limits")]
use windows_sys::Win32::System::Threading::{ALL_PROCESSOR_GROUPS, GetActiveProcessorCount};
use windows_sys::Win32::System::Threading::{
    CREATE_NEW_PROCESS_GROUP, CREATE_SUSPENDED, GetProcessAffinityMask, OpenThread, ResumeThread,
    SetProcessAffinityMask, THREAD_SUSPEND_RESUME,
};
#[cfg(feature = "process-control")]
use windows_sys::Win32::System::Threading::{
    GetExitCodeProcess, GetProcessIdOfThread, PROCESS_QUERY_INFORMATION, SuspendThread,
    THREAD_QUERY_LIMITED_INFORMATION, THREAD_SYNCHRONIZE, WaitForSingleObject,
};
use windows_sys::Win32::System::Threading::{OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION};
// The two rights `AssignProcessToJobObject` requires of its target, needed only by
// the bare-pid adoption path (`adopt(&Child)` borrows a handle the caller already
// holds, so it opens nothing).
#[cfg(feature = "process-control")]
use windows_sys::Win32::System::Threading::{PROCESS_SET_QUOTA, PROCESS_TERMINATE};
// EnumWindows + PostMessageW(WM_CLOSE) for the best-effort GUI-graceful tier: a
// windowed member (Electron/desktop tool/windowed service) receives no console
// CTRL event, so WM_CLOSE is the only soft "please close" it can act on before the
// TerminateJobObject fallback. Un-gated (the WM_CLOSE tier is core to graceful
// shutdown, not feature-gated).
use windows_sys::Win32::UI::WindowsAndMessaging::{
    EnumWindows, GetWindowThreadProcessId, PostMessageW, WM_CLOSE,
};
use windows_sys::core::BOOL;

use crate::Mechanism;
#[cfg(feature = "process-control")]
use crate::Signal;
#[cfg(feature = "limits")]
use crate::limits::{
    CappedAxes, LimitEvidence, LimitKind, LimitVerdict, ResourceLimits, limit_application_error,
    limit_application_error_with_context,
};
#[cfg(feature = "process-control")]
use crate::member::MemberInfo;
#[cfg(feature = "stats")]
use crate::stats::ProcessGroupStats;
#[cfg(feature = "stats")]
use crate::sys::{ProcIdentity, ProcMetrics};

pub(crate) struct Job {
    /// The job handle — deliberately non-inheritable and never duplicated:
    /// when this process dies (however abruptly), the kernel closes the last
    /// handle and `KILL_ON_JOB_CLOSE` takes the whole tree. That free
    /// kill-on-parent-death guarantee (documented on
    /// `Command::kill_on_parent_death`) breaks if a refactor ever duplicates
    /// or inherits this handle.
    ///
    /// One inherent gap (C10): a child is spawned `CREATE_SUSPENDED` and only then
    /// assigned to the job. If the **parent dies abruptly in that spawn→assign
    /// window** — after `CreateProcess` returns but before `AssignProcessToJobObject`
    /// — the child is not yet a job member, so kill-on-close can't reach it and it
    /// leaks as a permanently-*suspended* orphan (it never ran). The window is a
    /// few instructions wide and the orphan is inert (suspended), but it is not
    /// covered by the "kernel kills the tree even on abrupt parent death" headline.
    handle: HANDLE,
    /// Windows clears these masks when we update the extended limits.
    processor_masks: Vec<GROUP_AFFINITY>,
    /// Serializes ordinary and ConPTY create-suspended → assign → resume
    /// sequences against the `suspend`/`resume` member-thread walks. Without it,
    /// a walk landing between assign and launch's resume nests the new child's
    /// per-thread suspend count and can leave it suspended forever.
    suspend_lock: std::sync::Mutex<()>,
    /// Set by `graceful_shutdown(escalate=false)` so `Drop` clears
    /// `KILL_ON_JOB_CLOSE` before closing the handle, leaving survivors alive.
    skip_drop_kill: super::SkipDropKill,
    /// Pids of direct children spawned `CREATE_NEW_PROCESS_GROUP` for the opt-in
    /// console-CTRL graceful path (via
    /// [`Command::windows_graceful_ctrl_break`](crate::Command::windows_graceful_ctrl_break)).
    /// Empty unless a child opted in: `graceful_shutdown` takes the CTRL_BREAK →
    /// grace → `TerminateJobObject` path **iff** this contains a live leader, so
    /// the default atomic-kill behavior is untouched for every other job. Each pid
    /// is a console
    /// **process-group id** (equal to the leader's pid) addressable by
    /// `GenerateConsoleCtrlEvent`; a per-leader `IsProcessInJob` re-check at signal
    /// time keeps a recycled pid from diverting the event onto a stranger's group.
    ///
    /// Bounded, not merely monotonic (T-154): `spawn` prunes exited/non-member
    /// entries — via the same `process_is_in_job` recycle guard `signal_all`
    /// uses at teardown — before recording each new leader, so a long-lived
    /// shared `Job` that repeatedly spawns opt-in children does not grow this
    /// list for the job's whole lifetime; it stays bounded by the count of
    /// concurrently-live opt-in leaders. Between opt-in spawns a dead entry can
    /// sit here until the *next* opt-in spawn prunes it — harmless, since a dead
    /// pid is never a live job member and `signal_all`'s own guard already skips
    /// it at signal time.
    ctrl_break_leaders: std::sync::Mutex<Vec<u32>>,
    #[cfg(feature = "limits")]
    limit_messages: Option<LimitMessages>,
}

// The handle is owned solely by this struct and every Win32 job API used here is
// thread-safe, so the raw pointer is sound to send/share across threads.
unsafe impl Send for Job {}
unsafe impl Sync for Job {}

/// The worker drains the completion port even when nobody reads the report.
/// Only two flags survive each notification. The worker never holds a job handle.
#[cfg(feature = "limits")]
struct LimitMessages {
    port: std::sync::Arc<std::os::windows::io::OwnedHandle>,
    observed: std::sync::Arc<std::sync::atomic::AtomicU8>,
}

#[cfg(feature = "limits")]
impl LimitMessages {
    const MEMORY: u8 = 1;
    const PROCESSES: u8 = 2;
    const STOP: usize = 1;

    fn for_job(job: HANDLE) -> io::Result<Self> {
        use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
        use std::sync::{Arc, atomic::AtomicU8};
        use windows_sys::Win32::System::IO::{CreateIoCompletionPort, GetQueuedCompletionStatus};
        // SAFETY: INVALID_HANDLE_VALUE creates a new completion port.
        let raw =
            unsafe { CreateIoCompletionPort(INVALID_HANDLE_VALUE, std::ptr::null_mut(), 0, 1) };
        if raw.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the call returned a new handle for this function to close.
        let port = Arc::new(unsafe { OwnedHandle::from_raw_handle(raw) });
        let observed = Arc::new(AtomicU8::new(0));
        set_information_job_object(
            job,
            JobObjectAssociateCompletionPortInformation,
            &JOBOBJECT_ASSOCIATE_COMPLETION_PORT {
                CompletionKey: std::ptr::null_mut(),
                CompletionPort: raw,
            },
            "limit-messages",
        )?;
        let receiver = Arc::clone(&port);
        let flags = Arc::downgrade(&observed);
        std::thread::Builder::new()
            .name("processkit-limits".into())
            .spawn(move || {
                // Recheck the weak reference if posting the stop packet fails.
                const SHUTDOWN_CHECK_MS: u32 = 1000;
                while flags.strong_count() != 0 {
                    let (mut msg, mut key, mut data) = (0, 0, std::ptr::null_mut());
                    // SAFETY: receiver keeps the port open. Job data is an opaque value.
                    let ok = unsafe {
                        GetQueuedCompletionStatus(
                            receiver.as_raw_handle(),
                            &mut msg,
                            &mut key,
                            &mut data,
                            SHUTDOWN_CHECK_MS,
                        )
                    };
                    if ok == 0 {
                        if io::Error::last_os_error().raw_os_error()
                            == Some(windows_sys::Win32::Foundation::WAIT_TIMEOUT as i32)
                        {
                            continue;
                        }
                        break;
                    }
                    if key == Self::STOP {
                        break;
                    }
                    let bit = match msg {
                        JOB_OBJECT_MSG_JOB_MEMORY_LIMIT => Self::MEMORY,
                        JOB_OBJECT_MSG_ACTIVE_PROCESS_LIMIT => Self::PROCESSES,
                        _ => continue,
                    };
                    if let Some(state) = flags.upgrade() {
                        state.fetch_or(bit, std::sync::atomic::Ordering::Release);
                    }
                }
            })?;
        Ok(Self { port, observed })
    }

    fn post(&self, key: usize, message: u32) -> io::Result<()> {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::System::IO::PostQueuedCompletionStatus;
        let port = self.port.as_raw_handle();
        // SAFETY: the port is live and the packet carries no pointer.
        if unsafe { PostQueuedCompletionStatus(port, message, key, std::ptr::null_mut()) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    fn received(&self, kind: LimitKind) -> bool {
        let flag = match kind {
            LimitKind::Memory => Self::MEMORY,
            LimitKind::Processes => Self::PROCESSES,
            LimitKind::Cpu => return false,
        };
        self.observed.load(std::sync::atomic::Ordering::Acquire) & flag != 0
    }
}

#[cfg(feature = "limits")]
impl Drop for LimitMessages {
    fn drop(&mut self) {
        // Wake the worker now. Its weak reference also covers a failed post.
        let _ = self.post(Self::STOP, 0);
    }
}

/// The fault-injection axis label of the extended-limit info class — the flags +
/// memory/process caps written by `Job::new`, `update_limits` and `Drop`.
const EXTENDED_LIMIT_AXIS: &str = "extended-limit";
/// The fault-injection axis label of the CPU-rate-control info class — the separate
/// info class carrying the CPU hard cap.
#[cfg(feature = "limits")]
const CPU_RATE_AXIS: &str = "cpu-rate";

/// The extended-limit info class carries memory and process caps in one
/// indivisible Job Object call. If that combined call is rejected, the
/// documented deterministic attribution is memory when requested, otherwise
/// processes; a CPU-only request has no axis in this call and falls back to the
/// shared first-requested rule.
#[cfg(feature = "limits")]
fn extended_limit_kind(limits: &ResourceLimits) -> Option<LimitKind> {
    if limits.max_memory.is_some() {
        Some(LimitKind::Memory)
    } else if limits.max_processes.is_some() {
        Some(LimitKind::Processes)
    } else {
        None
    }
}

#[derive(Debug, Clone, Copy)]
struct ThreadSnapshotEntry {
    thread_id: u32,
    owner_process_id: u32,
}

trait ThreadSnapshotCursor {
    fn next_entry(&mut self) -> io::Result<Option<ThreadSnapshotEntry>>;
}

fn classify_toolhelp_false<T>(error: u32) -> io::Result<Option<T>> {
    if error == ERROR_NO_MORE_FILES {
        Ok(None)
    } else {
        Err(io::Error::from_raw_os_error(error as i32))
    }
}

fn classify_thread_snapshot_false(error: u32) -> io::Result<Option<ThreadSnapshotEntry>> {
    classify_toolhelp_false(error)
}

/// An owned ToolHelp snapshot cursor. Keeping the handle in this RAII wrapper
/// makes every first/next error path close it at the same single ownership point.
struct ToolhelpThreadSnapshot {
    handle: HANDLE,
    first: bool,
}

impl ToolhelpThreadSnapshot {
    fn open() -> io::Result<Self> {
        // SAFETY: TH32CS_SNAPTHREAD always snapshots all threads system-wide;
        // returns INVALID_HANDLE_VALUE on failure.
        let handle = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0) };
        if handle == INVALID_HANDLE_VALUE {
            Err(io::Error::last_os_error())
        } else {
            Ok(Self {
                handle,
                first: true,
            })
        }
    }
}

impl ThreadSnapshotCursor for ToolhelpThreadSnapshot {
    fn next_entry(&mut self) -> io::Result<Option<ThreadSnapshotEntry>> {
        let mut entry: THREADENTRY32 = unsafe { std::mem::zeroed() };
        entry.dwSize = std::mem::size_of::<THREADENTRY32>() as u32;

        // SAFETY: `handle` is a live ToolHelp snapshot and `entry` advertises
        // the exact buffer size expected by Thread32First/Thread32Next.
        let ok = unsafe {
            if self.first {
                self.first = false;
                Thread32First(self.handle, &mut entry)
            } else {
                Thread32Next(self.handle, &mut entry)
            }
        };
        if ok != 0 {
            return Ok(Some(ThreadSnapshotEntry {
                thread_id: entry.th32ThreadID,
                owner_process_id: entry.th32OwnerProcessID,
            }));
        }

        // GetLastError must be the first Win32 call after the FALSE result: even
        // CloseHandle can overwrite the thread-local error slot. NO_MORE_FILES
        // is the documented normal terminator; every other value is a failed
        // first/next operation and must reach the public suspend/resume caller.
        // SAFETY: GetLastError has no preconditions and reads the calling thread.
        let error = unsafe { GetLastError() };
        classify_thread_snapshot_false(error)
    }
}

impl Drop for ToolhelpThreadSnapshot {
    fn drop(&mut self) {
        // SAFETY: `handle` was returned by CreateToolhelp32Snapshot and this
        // wrapper is its sole owner, so Drop closes it exactly once.
        unsafe { CloseHandle(self.handle) };
    }
}

#[cfg(feature = "process-control")]
#[derive(Debug)]
struct ProcessSnapshotEntry {
    process_id: u32,
    parent_process_id: u32,
    executable: String,
}

#[cfg(feature = "process-control")]
trait ProcessSnapshotCursor {
    fn next_entry(&mut self) -> io::Result<Option<ProcessSnapshotEntry>>;
}

#[cfg(feature = "process-control")]
fn classify_process_snapshot_false(error: u32) -> io::Result<Option<ProcessSnapshotEntry>> {
    classify_toolhelp_false(error)
}

/// An owned process ToolHelp snapshot cursor. Keeping the handle in this RAII
/// wrapper makes first/next failures close the snapshot exactly once.
#[cfg(feature = "process-control")]
struct ToolhelpProcessSnapshot {
    handle: HANDLE,
    first: bool,
}

#[cfg(feature = "process-control")]
impl ToolhelpProcessSnapshot {
    fn open() -> io::Result<Self> {
        // SAFETY: TH32CS_SNAPPROCESS snapshots all processes system-wide;
        // returns INVALID_HANDLE_VALUE on failure.
        let handle = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0) };
        if handle == INVALID_HANDLE_VALUE {
            Err(io::Error::last_os_error())
        } else {
            Ok(Self {
                handle,
                first: true,
            })
        }
    }
}

#[cfg(feature = "process-control")]
impl ProcessSnapshotCursor for ToolhelpProcessSnapshot {
    fn next_entry(&mut self) -> io::Result<Option<ProcessSnapshotEntry>> {
        let mut entry: PROCESSENTRY32W = unsafe { std::mem::zeroed() };
        entry.dwSize = std::mem::size_of::<PROCESSENTRY32W>() as u32;

        // SAFETY: `handle` is a live ToolHelp snapshot and `entry` advertises
        // the exact buffer size expected by Process32FirstW/Process32NextW.
        let ok = unsafe {
            if self.first {
                self.first = false;
                Process32FirstW(self.handle, &mut entry)
            } else {
                Process32NextW(self.handle, &mut entry)
            }
        };
        if ok != 0 {
            // `szExeFile` is a NUL-terminated UTF-16 array; decode up to the NUL.
            let len = entry
                .szExeFile
                .iter()
                .position(|&c| c == 0)
                .unwrap_or(entry.szExeFile.len());
            return Ok(Some(ProcessSnapshotEntry {
                process_id: entry.th32ProcessID,
                parent_process_id: entry.th32ParentProcessID,
                executable: String::from_utf16_lossy(&entry.szExeFile[..len]),
            }));
        }

        // GetLastError must be the first Win32 call after the FALSE result: even
        // CloseHandle can overwrite the thread-local error slot. NO_MORE_FILES
        // is the documented normal terminator; every other value is a failed
        // first/next operation and must reach the metadata caller.
        // SAFETY: GetLastError has no preconditions and reads the calling thread.
        let error = unsafe { GetLastError() };
        classify_process_snapshot_false(error)
    }
}

#[cfg(feature = "process-control")]
impl Drop for ToolhelpProcessSnapshot {
    fn drop(&mut self) {
        // SAFETY: `handle` was returned by CreateToolhelp32Snapshot and this
        // wrapper is its sole owner, so Drop closes it exactly once.
        unsafe { CloseHandle(self.handle) };
    }
}

/// Apply `operation` to every snapshot entry owned by `members`.
///
/// A cursor failure has priority over an earlier per-thread operation failure:
/// it proves the walk itself stopped before every remaining thread was even
/// attempted. After a normal end, the last per-thread failure is returned, which
/// preserves the existing best-effort sweep semantics.
#[cfg(feature = "process-control")]
fn walk_member_threads<C, F>(
    mut cursor: C,
    members: &std::collections::HashSet<u32>,
    mut operation: F,
) -> io::Result<()>
where
    C: ThreadSnapshotCursor,
    F: FnMut(ThreadSnapshotEntry) -> io::Result<()>,
{
    let mut last_operation_error = None;
    while let Some(entry) = cursor.next_entry()? {
        if members.contains(&entry.owner_process_id)
            && let Err(error) = operation(entry)
        {
            last_operation_error = Some(error);
        }
    }

    match last_operation_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

#[cfg(all(test, feature = "process-control"))]
thread_local! {
    static INJECTED_THREAD_WALK_ERROR: std::cell::Cell<Option<i32>> = const {
        std::cell::Cell::new(None)
    };
}

#[cfg(all(test, feature = "process-control"))]
struct InjectedThreadWalkError {
    previous: Option<i32>,
}

#[cfg(all(test, feature = "process-control"))]
fn inject_thread_walk_error(code: i32) -> InjectedThreadWalkError {
    let previous = INJECTED_THREAD_WALK_ERROR.with(|injected| injected.replace(Some(code)));
    InjectedThreadWalkError { previous }
}

#[cfg(all(test, feature = "process-control"))]
impl Drop for InjectedThreadWalkError {
    fn drop(&mut self) {
        INJECTED_THREAD_WALK_ERROR.with(|injected| injected.set(self.previous));
    }
}

#[cfg(all(test, feature = "process-control"))]
thread_local! {
    static INJECTED_PROCESS_SNAPSHOT_ERROR: std::cell::Cell<Option<i32>> = const {
        std::cell::Cell::new(None)
    };
}

#[cfg(all(test, feature = "process-control"))]
struct InjectedProcessSnapshotError {
    previous: Option<i32>,
}

#[cfg(all(test, feature = "process-control"))]
fn inject_process_snapshot_error(code: i32) -> InjectedProcessSnapshotError {
    let previous = INJECTED_PROCESS_SNAPSHOT_ERROR.with(|injected| injected.replace(Some(code)));
    InjectedProcessSnapshotError { previous }
}

#[cfg(all(test, feature = "process-control"))]
impl Drop for InjectedProcessSnapshotError {
    fn drop(&mut self) {
        INJECTED_PROCESS_SNAPSHOT_ERROR.with(|injected| injected.set(self.previous));
    }
}

/// The single boundary every `SetInformationJobObject` call in this backend passes
/// through — the Job Object's one "apply this limit/flag set" primitive.
///
/// Behaviorally it is the bare Win32 call plus the usual `BOOL`→[`io::Result`]
/// conversion, with the buffer pointer and length *derived from `info`'s type* so no
/// call site can pass a size that disagrees with what it hands over. `axis` names
/// which info class is being written (see [`EXTENDED_LIMIT_AXIS`] /
/// [`CPU_RATE_AXIS`]) solely so a `cfg(test)` rule can address one of them;
/// production ignores it.
///
/// Funnelling all call sites through here is also what makes "the second axis
/// fails after the first one really applied" a deterministic unit test rather than a
/// hand-built host — see the `sys::fault_injection` module (test builds only, hence
/// the bare reference — an intra-doc link to a `cfg(test)` item breaks the rustdoc
/// build) for why the seam has this shape.
fn set_information_job_object<T: ?Sized>(
    handle: HANDLE,
    class: JOBOBJECTINFOCLASS,
    info: &T,
    axis: &'static str,
) -> io::Result<()> {
    #[cfg(test)]
    if let Some(injected) = crate::sys::fault_injection::check(
        crate::sys::fault_injection::Site::JobObjectSetInformation,
        axis,
    ) {
        return Err(injected);
    }
    #[cfg(not(test))]
    let _ = axis;
    // SAFETY: `info` is a live, fully-initialised `T` and the length passed is
    // exactly its size, so the kernel reads only initialised memory that stays
    // valid for the duration of the call. Handing over a `T` that matches `class`
    // is a domain invariant of the caller, not a memory-safety one — a mismatch is
    // rejected by the OS (`ERROR_INVALID_PARAMETER`).
    let ok = unsafe {
        SetInformationJobObject(
            handle,
            class,
            std::ptr::from_ref(info).cast(),
            std::mem::size_of_val(info) as u32,
        )
    };
    if ok == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

/// An enclosing job can override a successful affinity request.
fn apply_process_affinity(process: HANDLE, mask: usize) -> io::Result<()> {
    // SAFETY: the caller holds `process` open with query and set rights.
    if unsafe { SetProcessAffinityMask(process, mask) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let mut applied = 0usize;
    let mut system = 0usize;
    // SAFETY: the out pointers are live, and the handle is as above.
    if unsafe { GetProcessAffinityMask(process, &mut applied, &mut system) } == 0 {
        return Err(io::Error::last_os_error());
    }
    verify_affinity(mask, applied)
}

fn verify_affinity(mask: usize, applied: usize) -> io::Result<()> {
    if applied != mask {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("requested affinity {mask:#x}, effective affinity {applied:#x}"),
        ));
    }
    Ok(())
}

impl Job {
    #[cfg(feature = "limits")]
    pub(crate) fn collect_limit_messages(&mut self) -> io::Result<()> {
        self.limit_messages = Some(LimitMessages::for_job(self.handle)?);
        Ok(())
    }

    #[cfg(feature = "limits")]
    pub(crate) fn received_limit_message(&self, kind: LimitKind) -> bool {
        self.limit_messages
            .as_ref()
            .is_some_and(|messages| messages.received(kind))
    }

    pub(crate) fn place_on_processors(&mut self, processors: &[(u16, usize)]) -> io::Result<()> {
        let mut groups = std::collections::HashSet::new();
        for &(group, mask) in processors {
            if mask == 0 || !groups.insert(group) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "each processor group needs one nonzero mask",
                ));
            }
            self.processor_masks.push(GROUP_AFFINITY {
                Group: group,
                Mask: mask,
                Reserved: [0; 3],
            });
        }
        self.apply_processor_masks()
    }

    fn apply_processor_masks(&self) -> io::Result<()> {
        if self.processor_masks.is_empty() {
            return Ok(());
        }
        set_information_job_object(
            self.handle,
            JobObjectGroupInformationEx,
            self.processor_masks.as_slice(),
            "processors",
        )
    }

    pub(crate) fn new(#[cfg(feature = "limits")] limits: &ResourceLimits) -> io::Result<Self> {
        // SAFETY: null name/attributes request an unnamed job with defaults.
        let handle = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
        if handle.is_null() {
            return Err(io::Error::last_os_error());
        }
        let job = Job {
            handle,
            processor_masks: Vec::new(),
            suspend_lock: std::sync::Mutex::new(()),
            skip_drop_kill: super::SkipDropKill::new(),
            ctrl_break_leaders: std::sync::Mutex::new(Vec::new()),
            #[cfg(feature = "limits")]
            limit_messages: None,
        };

        // Kill every process in the job once the last handle closes — i.e. when
        // this struct drops or the owning process dies. This is the Windows
        // analogue of `cgroup.kill` / `killpg`. The memory and process-count caps
        // ride along on the same extended-limit struct.
        let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { std::mem::zeroed() };
        info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        #[cfg(feature = "limits")]
        {
            if let Some(bytes) = limits.max_memory {
                info.BasicLimitInformation.LimitFlags |= JOB_OBJECT_LIMIT_JOB_MEMORY;
                // `JobMemoryLimit` is SIZE_T; saturate rather than wrap on a 32-bit host.
                info.JobMemoryLimit = usize::try_from(bytes).unwrap_or(usize::MAX);
            }
            if let Some(n) = limits.max_processes {
                info.BasicLimitInformation.LimitFlags |= JOB_OBJECT_LIMIT_ACTIVE_PROCESS;
                info.BasicLimitInformation.ActiveProcessLimit = n;
            }
        }
        // On failure `job` drops here, closing the handle — no leak.
        let extended_result = set_information_job_object(
            job.handle,
            JobObjectExtendedLimitInformation,
            &info,
            EXTENDED_LIMIT_AXIS,
        );
        #[cfg(feature = "limits")]
        if let Err(source) = extended_result {
            if let Some(kind) = extended_limit_kind(limits) {
                return Err(limit_application_error(kind, source));
            }
            return Err(source);
        }
        #[cfg(not(feature = "limits"))]
        extended_result?;

        #[cfg(feature = "limits")]
        if let Some(cores) = limits.cpu_quota {
            let cpu = cpu_rate_control(cores)?;
            // `job` drops (closing the handle) on the error path.
            if let Err(source) = set_information_job_object(
                job.handle,
                JobObjectCpuRateControlInformation,
                &cpu,
                CPU_RATE_AXIS,
            ) {
                return Err(limit_application_error(LimitKind::Cpu, source));
            }
        }

        Ok(job)
    }

    /// Re-apply a fresh [`ResourceLimits`] set to the **live** Job Object — the
    /// backend for [`ProcessGroup::update_limits`](crate::ProcessGroup::update_limits).
    ///
    /// Reissues the exact two `SetInformationJobObject` calls
    /// [`new`](Self::new) makes at creation
    /// (`JOBOBJECT_EXTENDED_LIMIT_INFORMATION` + `JOBOBJECT_CPU_RATE_CONTROL_INFORMATION`),
    /// so the semantics are a **full replacement**: an axis left `None` clears its
    /// limit flag and the job is unbounded on that axis again, exactly as if the
    /// group had been created with that axis unset.
    ///
    /// `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` is deliberately OR'd back into
    /// `LimitFlags`: the extended-limit struct carries *both* the containment flag
    /// and the memory/process caps, and `SetInformationJobObject` overwrites the
    /// whole `LimitFlags`, so re-writing it without kill-on-close would silently
    /// strip the tree's kill-on-drop guarantee. The CPU-rate struct is written
    /// unconditionally — `ControlFlags = 0` (no `ENABLE`) is how a previously-set
    /// hard cap is cleared, so a removed `cpu_quota` reliably lifts the cap rather
    /// than leaving a stale one in place.
    #[cfg(feature = "limits")]
    pub(crate) fn update_limits(&self, limits: &ResourceLimits) -> io::Result<()> {
        // Resolve the CPU rate before changing any limits. A zeroed control
        // structure clears a previous cap when the new limits omit it.
        let cpu = limits
            .cpu_quota
            .map(cpu_rate_control)
            .transpose()?
            .unwrap_or_default();

        // Rebuild the extended-limit struct from scratch, exactly as `new` does:
        // kill-on-close is always present, and only the requested (Some) caps set
        // their flags — a None axis is left with its flag clear, i.e. unbounded.
        let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { std::mem::zeroed() };
        info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        if let Some(bytes) = limits.max_memory {
            info.BasicLimitInformation.LimitFlags |= JOB_OBJECT_LIMIT_JOB_MEMORY;
            info.JobMemoryLimit = usize::try_from(bytes).unwrap_or(usize::MAX);
        }
        if let Some(n) = limits.max_processes {
            info.BasicLimitInformation.LimitFlags |= JOB_OBJECT_LIMIT_ACTIVE_PROCESS;
            info.BasicLimitInformation.ActiveProcessLimit = n;
        }
        if let Err(err) = set_information_job_object(
            self.handle,
            JobObjectExtendedLimitInformation,
            &info,
            EXTENDED_LIMIT_AXIS,
        ) {
            return Err(match extended_limit_kind(limits) {
                Some(kind) => limit_application_error_with_context(
                    kind,
                    err,
                    format!("{EXTENDED_LIMIT_AXIS} reissue"),
                ),
                None => io::Error::new(err.kind(), format!("{EXTENDED_LIMIT_AXIS} reissue: {err}")),
            });
        }

        self.apply_processor_masks()?;
        if let Err(err) = set_information_job_object(
            self.handle,
            JobObjectCpuRateControlInformation,
            &cpu,
            CPU_RATE_AXIS,
        ) {
            // Clearing a CPU cap (cpu_quota == None → ControlFlags = 0) on a job
            // that never had rate control enabled is rejected with
            // `ERROR_INVALID_PARAMETER` — there is nothing to disable. The desired
            // state (no CPU cap) already holds, so that specific case is a success,
            // not a failure. A real failure while *setting* a cap (cpu_quota
            // Some), or any other error kind, still propagates.
            let benign_clear = limits.cpu_quota.is_none()
                && err.raw_os_error()
                    == Some(windows_sys::Win32::Foundation::ERROR_INVALID_PARAMETER as i32);
            if !benign_clear {
                return Err(match limits.cpu_quota {
                    Some(_) => limit_application_error_with_context(
                        LimitKind::Cpu,
                        err,
                        format!("{CPU_RATE_AXIS} reissue"),
                    ),
                    None => io::Error::new(err.kind(), format!("{CPU_RATE_AXIS} reissue: {err}")),
                });
            }
        }
        Ok(())
    }

    pub(crate) fn spawn(
        &self,
        cmd: &mut Command,
        opts: &crate::sys::SpawnOptions,
    ) -> io::Result<Child> {
        // Race-free containment: start the child's primary thread SUSPENDED so no
        // user code runs (and nothing can fork) before the process is in the job;
        // assign it, then resume. This closes the old spawn→assign window in
        // which a fast-forking child could have escaped the job. Win32 exposes
        // no flag getter, so this overwrite is also where the Command-carried
        // extras (e.g. CREATE_NO_WINDOW) are OR'd back in.
        //
        // Opt-in graceful CTRL path: OR in CREATE_NEW_PROCESS_GROUP so the direct
        // child becomes its own console process group, addressable by its pid via
        // `GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT, pid)` at graceful teardown.
        // A side effect is that CTRL_C is disabled for the new group by default —
        // CTRL_BREAK, which the teardown sends, is unaffected.
        use std::os::windows::process::CommandExt;
        let mut flags = CREATE_SUSPENDED | opts.creation_flags;
        if opts.windows_new_process_group {
            flags |= CREATE_NEW_PROCESS_GROUP;
        }
        cmd.as_std_mut().creation_flags(flags);

        // Arm a reaper for the window between spawn and containment: the child is
        // suspended and not yet in the job, so until `AssignProcessToJobObject`
        // succeeds nothing would reap it — an early return or panic here would
        // leak a suspended orphan. Disarmed once contained, restoring the normal
        // "the job owns teardown" semantics. (A permanent `kill_on_drop` would
        // instead fight `graceful_shutdown(escalate=false)` survivor-sparing, and
        // tokio can't toggle it off after spawn.) Arm it *before* reading the
        // fallible `id()`/`raw_handle()` so even their `?` early-returns reap.
        let child = {
            // Headless ConPTY temporarily changes process-global std handles;
            // use its shared spawn lock so this ordinary child cannot observe
            // those null slots while std resolves inherited stdio.
            let _spawn_guard = crate::sys::process_spawn_lock();
            cmd.spawn()?
        };
        let guard = UncontainedChildGuard::arm(child);
        let pid = guard.child().id().ok_or_else(|| {
            io::Error::other("child exited before it could be assigned to the job")
        })?;
        let handle = guard.child().raw_handle().ok_or_else(|| {
            io::Error::other("child exited before it could be assigned to the job")
        })?;
        // Hold the suspend lock across assign → resume: once assigned, the pid
        // is visible to a concurrent suspend()/resume() member walk, which
        // would otherwise skew the still-suspended primary thread's count
        // (suspend counts nest) and strand or prematurely release the child.
        // Poisoning is impossible to act on here — recover the guard.
        let _suspend_guard = self
            .suspend_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // SAFETY: the raw handle is valid until the child is dropped; `guard`
        // owns the child for the rest of this scope, well past this call.
        //
        // Nested jobs: if THIS process is itself inside a Job Object that forbids
        // breakaway, the assign can fail with `ERROR_ACCESS_DENIED`. On Windows 8+
        // jobs nest (the child joins our job *and* the outer one), so the common
        // case works; we do not set a breakaway flag (that would let children
        // escape our containment). On failure the suspended child is reaped (the
        // guard) and the error surfaced — we never leak an uncontained child.
        let ok = unsafe { AssignProcessToJobObject(self.handle, handle as HANDLE) };
        if ok == 0 {
            // The reaper kills the still-suspended child as `guard` drops.
            return Err(io::Error::last_os_error());
        }
        if let Some(mask) = opts.cpu_affinity {
            // Still suspended and owned by `guard`; a rejected mask cannot leak
            // or briefly run with the inherited affinity.
            apply_process_affinity(handle as HANDLE, mask)?;
        }
        // Contained — release the primary thread. A failure here would strand a
        // suspended-but-contained process; the reaper kills it as `guard` drops.
        resume_process_threads(pid, handle as HANDLE)?;
        // Re-arm the kill-on-drop backstop now the child is contained: a prior
        // graceful_shutdown(escalate=false) latched skip_drop_kill to spare
        // survivors; a fresh member must not be spared by that stale latch on
        // Drop. Done after successful containment so a failed spawn leaves the
        // spared survivors alone.
        self.skip_drop_kill.clear();
        // Opt-in: record this direct child as a console-CTRL leader so a later
        // graceful_shutdown addresses it with GenerateConsoleCtrlEvent. Recorded
        // only after successful containment (so a failed spawn tracks nothing) and
        // only when the child was actually spawned into its own process group.
        if opts.windows_new_process_group {
            self.record_ctrl_break_leader(pid);
        }
        Ok(guard.disarm())
    }

    /// Complete containment for a raw ConPTY child while applying the same Job
    /// state disciplines as [`spawn`](Self::spawn): serialize against group
    /// suspend/resume walks, resume through the full suspend count, re-arm
    /// kill-on-close, and record an opt-in console process-group leader.
    #[cfg(feature = "pty")]
    pub(crate) fn contain_pty_child(
        &self,
        process: HANDLE,
        primary_thread: HANDLE,
        pid: u32,
        opts: &crate::sys::SpawnOptions,
    ) -> io::Result<()> {
        // Poisoning is unactionable here: the lock protects OS state that still
        // needs a deterministic assign → resume completion on the next attempt.
        let _suspend_guard = self
            .suspend_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // SAFETY: both handles come from the still-live `CreateProcessW` result;
        // the caller retains ownership and performs complete cleanup on error.
        if unsafe { AssignProcessToJobObject(self.handle, process) } == 0 {
            return Err(io::Error::last_os_error());
        }
        if let Some(mask) = opts.cpu_affinity {
            apply_process_affinity(process, mask)?;
        }
        resume_thread_handle(primary_thread)?;

        self.skip_drop_kill.clear();
        if opts.windows_new_process_group {
            self.record_ctrl_break_leader(pid);
        }
        Ok(())
    }

    /// Record a direct child created as a console process-group leader, pruning
    /// exited entries while remaining safe if Windows recycled a pid.
    fn record_ctrl_break_leader(&self, pid: u32) {
        let mut leaders = self
            .ctrl_break_leaders
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // Reuse the signal path's recycle-safe membership check. A stale pid
        // recycled for this new member is retained and then deduplicated below.
        leaders.retain(|&leader| process_is_in_job(leader, self.handle));
        if !leaders.contains(&pid) {
            leaders.push(pid);
        }
    }

    /// Spawn `cmd` under a ConPTY pseudoconsole and assign the child to **this**
    /// Job Object, so the PTY child is contained identically to
    /// [`spawn`](Self::spawn). `env` is the child's resolved environment for the
    /// raw `CreateProcessW` path (which bypasses `std`'s env handling).
    #[cfg(feature = "pty")]
    pub(crate) fn spawn_pty(
        &self,
        cmd: &mut Command,
        opts: &crate::sys::SpawnOptions,
        env: Option<Vec<(std::ffi::OsString, std::ffi::OsString)>>,
    ) -> io::Result<crate::sys::pty::PtySpawn> {
        crate::sys::pty::spawn_pty(cmd, opts, env, self)
    }

    #[cfg(feature = "process-control")]
    pub(crate) fn adopt(&self, child: &Child) -> io::Result<()> {
        let handle = child
            .raw_handle()
            .ok_or_else(|| io::Error::other("child has no handle (already exited?)"))?;
        // SAFETY: the raw handle is valid while `child` is alive (borrowed here).
        let ok = unsafe { AssignProcessToJobObject(self.handle, handle as HANDLE) };
        if ok == 0 {
            let err = io::Error::last_os_error();
            // The assign fails for an already-terminated process. If the child has
            // in fact exited there is nothing to contain — return Ok (matching the
            // pgroup/cgroup backends); a genuine failure on a still-LIVE process
            // still propagates.
            if process_has_exited(handle as HANDLE) {
                return Ok(());
            }
            return Err(err);
        }
        // A new killable member joined the job — re-arm the kill-on-drop backstop
        // so a prior graceful_shutdown(escalate=false) latch doesn't spare it.
        self.skip_drop_kill.clear();
        Ok(())
    }

    /// Adopt an **external** process named only by `pid` — the Windows backend of
    /// [`ProcessGroup::adopt_external`](crate::ProcessGroup::adopt_external).
    ///
    /// The number is used **exactly once**, by the `OpenProcess` below; from there
    /// on the whole adoption runs on the returned handle, which is a reference to
    /// the process *object* rather than to the number. That is what the other
    /// backends have to approximate with a start-time token: there is no second
    /// number lookup to straddle a recycle, and `AssignProcessToJobObject` puts the
    /// object — not the number — into the job, so every later verb
    /// (`TerminateJobObject`, the member list, `Drop`'s kill-on-close) acts on job
    /// membership the kernel maintains per process object.
    ///
    /// The open asks for exactly the three rights this needs and no more:
    /// `PROCESS_SET_QUOTA | PROCESS_TERMINATE` are what
    /// [`AssignProcessToJobObject`] requires of its target, and
    /// `PROCESS_QUERY_LIMITED_INFORMATION` is what tells a rejected assign apart
    /// from an already-terminated one ([`process_has_exited`]). A process the
    /// caller may not open that widely — one running as another user, at a higher
    /// integrity level, or protected — fails here rather than half-way through.
    ///
    /// The `# Errors` mapping mirrors [`process_info`]'s existence oracle:
    /// `ERROR_INVALID_PARAMETER` from `OpenProcess` is the sole "no such pid"
    /// answer and becomes `NotFound`; every other open failure (notably
    /// `ERROR_ACCESS_DENIED`) is surfaced as itself, never as "dead".
    ///
    /// **A target already in another job, and what that costs.** Since Windows 8 a
    /// process may belong to several nested jobs, so "already in a job" is not by
    /// itself a refusal — but the assign that succeeds makes **this job a child job
    /// of the one the process was already in**, and membership of a child job is
    /// membership of every job above it. From then on the outer job's terminate (or
    /// its close, while it kills on close) reaches this job's members, including
    /// ones spawned after the adoption, and the outer job's limits apply to them —
    /// neither of which this crate can revoke, and both of which the public contract
    /// on [`ProcessGroup::adopt_external`](crate::ProcessGroup::adopt_external)
    /// therefore states rather than leaves to be discovered.
    ///
    /// Whether the assign succeeds is not a property of the target alone. Observed
    /// on Windows 11 (both cases live in `tests/integration/process_control.rs`):
    /// with this job still **empty** it succeeds; with a process this job already
    /// holds — one outside the outer job's hierarchy — the same call is refused
    /// `ERROR_ACCESS_DENIED`. The kernel owns that rule, so nothing here predicts
    /// it: a refusal is surfaced as the error it is, never as containment.
    #[cfg(feature = "process-control")]
    pub(crate) fn adopt_external(&self, pid: u32) -> io::Result<()> {
        // SAFETY: opens by pid with exactly the rights the assign and the
        // exited-check need; null on failure.
        let handle = unsafe {
            OpenProcess(
                PROCESS_SET_QUOTA | PROCESS_TERMINATE | PROCESS_QUERY_LIMITED_INFORMATION,
                0,
                pid,
            )
        };
        if handle.is_null() {
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(ERROR_INVALID_PARAMETER as i32) {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("no process with pid {pid} to adopt"),
                ));
            }
            return Err(err);
        }
        let outcome = self.assign_opened_process(handle);
        // SAFETY: handle came from OpenProcess and is closed exactly once. The job
        // holds its own reference to any process it took in, so closing this one
        // does not release the membership.
        unsafe { CloseHandle(handle) };
        outcome
    }

    /// The assign step of [`adopt_external`](Self::adopt_external), split out so the
    /// handle it borrows is closed on every path out (a `?` in the caller would
    /// leak it).
    ///
    /// `handle` must be open with `PROCESS_SET_QUOTA | PROCESS_TERMINATE` (the
    /// assign) and `PROCESS_QUERY_LIMITED_INFORMATION` (the exited-check).
    #[cfg(feature = "process-control")]
    fn assign_opened_process(&self, handle: HANDLE) -> io::Result<()> {
        // SAFETY: `self.handle` is a valid job handle and `handle` a valid,
        // caller-owned process handle for the duration of the call.
        if unsafe { AssignProcessToJobObject(self.handle, handle) } == 0 {
            let err = io::Error::last_os_error();
            // The assign fails for an already-terminated process. If it has in fact
            // exited there is nothing to contain — return Ok, exactly as `adopt`
            // and the unix backends answer for an exited-but-unreaped target; a
            // genuine failure on a still-LIVE process still propagates.
            if process_has_exited(handle) {
                return Ok(());
            }
            return Err(err);
        }
        // A new killable member joined the job — re-arm the kill-on-drop backstop
        // so a prior graceful_shutdown(escalate=false) latch doesn't spare it.
        self.skip_drop_kill.clear();
        Ok(())
    }

    pub(crate) fn kill_all(&self) -> io::Result<()> {
        // SAFETY: `self.handle` is a valid job handle for the lifetime of self.
        let ok = unsafe { TerminateJobObject(self.handle, 1) };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    /// A Job Object has no POSIX signals, but two portable soft triggers exist:
    /// `Kill` maps to the atomic job terminate; `Int`/`Term` get a best-effort
    /// soft close — `GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT)` to any console
    /// process-group leader (`windows_graceful_ctrl_break`) plus `WM_CLOSE` to any
    /// windowed member. This is the `signal`-verb analogue of the graceful-shutdown
    /// soft tier, but a one-shot broadcast: it TRIGGERS a clean exit without waiting
    /// or escalating. `Unsupported` is returned for `Int`/`Term` only when the group
    /// has NEITHER a CTRL-capable leader NOR a windowed member (nothing a soft close
    /// could reach); every other non-`Kill` signal stays unsupported so the caller
    /// never believes a reload/interrupt was delivered.
    #[cfg(feature = "process-control")]
    pub(crate) fn signal(&self, sig: Signal) -> io::Result<()> {
        match sig {
            Signal::Kill => self.kill_all(),
            Signal::Int | Signal::Term => {
                // Best-effort soft close: CTRL_BREAK to live console leaders plus
                // WM_CLOSE to windowed members. Neither waits — a `signal` is a
                // one-shot broadcast, not a teardown (contrast `graceful_shutdown`,
                // which then polls and escalates).
                let leaders = self
                    .ctrl_break_leaders
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .clone();
                let signalled = ctrl_break_live_leaders(&leaders, self.handle);
                let closed = close_member_windows(self.handle);
                // Unsupported ONLY when there was nothing to soft-close: no live
                // console leader and no windowed member. A Job Object still has no
                // way to deliver a POSIX Int/Term to such a group.
                if signalled == 0 && closed == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::Unsupported,
                        format!(
                            "signal({sig:?}): no console-CTRL or windowed member to soft-close"
                        ),
                    ));
                }
                Ok(())
            }
            other => Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!("signal({other:?})"),
            )),
        }
    }

    /// The reach of a soft `Int`/`Term` stop on this job right now — a
    /// side-effect-free capability probe answering the exact question
    /// `signal(Int/Term)` would act on, but **without** delivering anything.
    ///
    /// A Job Object has no POSIX signal, so a soft stop reaches only members it can
    /// *trigger*: a live recorded console-CTRL leader (opted in via
    /// `windows_new_process_group` / `windows_graceful_ctrl_break`) or any live
    /// member owning a top-level window (`WM_CLOSE`). Reports
    /// [`OptInMembers`](crate::SoftStopScope::OptInMembers) when at least one such
    /// member is live, else [`Unsupported`](crate::SoftStopScope::Unsupported) —
    /// matching where `signal(Int/Term)` returns `Ok` versus `Unsupported`.
    ///
    /// Read from the same live-membership primitives the delivery path uses
    /// (`ctrl_break_leader_is_live` — the shared recycle-safe `IsProcessInJob`
    /// guard — and the probe-mode `job_has_windowed_member`), so it never sends a
    /// `GenerateConsoleCtrlEvent`, never posts a `WM_CLOSE`, and never mutates the
    /// recorded-leader list (no pruning) — asking cannot change the answer to a
    /// later `signal`.
    #[cfg(feature = "process-control")]
    pub(crate) fn soft_stop_scope(&self) -> crate::SoftStopScope {
        let leaders = self
            .ctrl_break_leaders
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        let has_live_leader = has_live_ctrl_break_leader(&leaders, self.handle);
        if has_live_leader || job_has_windowed_member(self.handle) {
            crate::SoftStopScope::OptInMembers
        } else {
            crate::SoftStopScope::Unsupported
        }
    }

    #[cfg(feature = "process-control")]
    pub(crate) fn suspend(&self) -> io::Result<()> {
        self.for_each_member_thread(true)
    }

    #[cfg(feature = "process-control")]
    pub(crate) fn resume(&self) -> io::Result<()> {
        self.for_each_member_thread(false)
    }

    /// The pids currently assigned to the job (whole tree).
    #[cfg(feature = "process-control")]
    pub(crate) fn members(&self) -> io::Result<Vec<u32>> {
        job_member_pids(self.handle)
    }

    /// The whole tree's members enriched with ppid / image name / start time.
    ///
    /// The member set is the same whole-tree pid list as [`members`](Self::members).
    /// Parent pid and image name come from a single system-wide `Toolhelp32`
    /// process snapshot; the start time (creation `FILETIME`) from a per-pid
    /// handle. A member the snapshot doesn't list exited between the job
    /// enumeration and the snapshot and is skipped (a vanished member, never a
    /// fabricated record). `Err` only if the job membership can't be read *or* the
    /// metadata snapshot can't be created or completely enumerated (a total inability
    /// to read metadata, distinct from one pid vanishing).
    #[cfg(feature = "process-control")]
    pub(crate) fn members_info(&self) -> io::Result<Vec<MemberInfo>> {
        let pids = job_member_pids(self.handle)?;
        let meta = snapshot_process_metadata()?;
        let mut out = Vec::with_capacity(pids.len());
        for pid in pids {
            // A member absent from the snapshot exited between the job
            // enumeration and the snapshot — skip it (the documented race), never
            // fabricating ppid/exe for a pid we couldn't observe alive.
            let Some((ppid, exe)) = meta.get(&pid) else {
                continue;
            };
            // Start time via a per-pid handle. `None` if the process vanished in
            // this even-later window: the ppid/exe captured while it was alive
            // still stand, so the record is kept (only the finer start-time anchor
            // is missing), matching the honest-`Option` contract.
            let start_time = process_start_time(pid);
            out.push(MemberInfo::new(
                pid,
                Some(*ppid),
                Some(exe.clone()),
                start_time,
            ));
        }
        Ok(out)
    }

    /// Suspend or resume every thread of every process currently in the job.
    ///
    /// The walk can miss threads or processes created after it starts, and
    /// `SuspendThread`/`ResumeThread` maintain per-thread suspend *counts*
    /// (nested suspends need matching resumes). A thread that exits mid-walk is
    /// vacuously handled (not a failure); a genuine `SuspendThread`/
    /// `ResumeThread` failure on a still-open thread does not abort the walk and
    /// is reported after every member has been attempted.
    ///
    /// Guard against pid reuse (C13) by checking job membership on the same
    /// process handle used to enumerate threads. The ToolHelp fallback checks
    /// each thread's process and job membership from the snapshot.
    #[cfg(feature = "process-control")]
    fn for_each_member_thread(&self, suspend: bool) -> io::Result<()> {
        // Mutually exclusive with `spawn`'s assign → resume window (see the
        // `suspend_lock` field doc); held across the pid query AND the walk so
        // the member set can't include a mid-spawn, still-suspended child.
        let _guard = self
            .suspend_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        #[cfg(test)]
        if let Some(code) = INJECTED_THREAD_WALK_ERROR.with(|injected| injected.replace(None)) {
            return Err(io::Error::from_raw_os_error(code));
        }

        let members = job_member_pids(self.handle)?;
        if members.is_empty() {
            // An empty job is trivially suspended/resumed.
            return Ok(());
        }

        if let Some(next) = nt_get_next_thread() {
            // Retrying a partial walk via ToolHelp would change suspend counts twice.
            let mut last_error = None;
            for pid in members {
                if let Err(err) = walk_member_process(next, pid, self.handle, suspend) {
                    last_error = Some(err);
                }
            }
            return last_error.map_or(Ok(()), Err);
        }

        let members = members.into_iter().collect();
        let snapshot = ToolhelpThreadSnapshot::open()?;
        walk_member_threads(snapshot, &members, |entry| {
            suspend_or_resume_thread(
                entry.thread_id,
                entry.owner_process_id,
                self.handle,
                suspend,
            )
        })
    }

    pub(crate) async fn graceful_shutdown(
        &self,
        signal: i32,
        timeout: Duration,
        escalate: bool,
    ) -> io::Result<super::graceful::GracefulOutcome> {
        // Soft-shutdown tier: a Windows Job Object has no POSIX SIGTERM, but there
        // ARE two best-effort ways to *trigger* a clean exit before the atomic
        // kill —
        //   * a direct child spawned into its own console process group
        //     (`windows_graceful_ctrl_break`), addressable by
        //     `GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT)`; and
        //   * ANY live member that owns a top-level window (an Electron app, a
        //     desktop tool, a windowed service), addressable by `WM_CLOSE`.
        // When either exists, drive the SAME shared escalation loop the unix
        // backends use: soft-signal (CTRL_BREAK + WM_CLOSE), poll the job's
        // active-process count up to `timeout`, then `TerminateJobObject` survivors
        // (escalate) or spare them (!escalate). The driver owns the
        // `begin_shutdown`/`request` epoch handshake, so the re-arm race is handled
        // there, exactly as on unix. The WM_CLOSE broadcast itself is issued once,
        // inside the target's `signal_all`, so the loop's soft-signal step stays the
        // single source of the trigger.
        let leaders = self
            .ctrl_break_leaders
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        let has_live_leader = has_live_ctrl_break_leader(&leaders, self.handle);
        if has_live_leader || job_has_windowed_member(self.handle) {
            let target = SoftShutdownTarget { job: self, leaders };
            return super::graceful::run(&target, &self.skip_drop_kill, signal, timeout, escalate)
                .await;
        }

        // Default path — no console-CTRL leader and no windowed member, so nothing
        // can *trigger* a soft exit. A Job Object has no graceful tier: no Windows
        // equivalent of SIGTERM, and the kill is atomic. When `escalate=true`, kill
        // the tree immediately. When `escalate=false`, skip the kill and let
        // survivors run; `Drop` will clear `KILL_ON_JOB_CLOSE` before closing the
        // handle so the tree is not implicitly killed then either.
        //
        // The `timeout` is deliberately NOT used as a drain window (C6): without a
        // soft signal there is nothing to *trigger* a graceful exit, so polling for
        // a natural exit up to `timeout` would, for the common case of a child that
        // ignores the (absent) signal, only delay the inevitable kill by the whole
        // grace — a data-losing 30 s stall, not a graceful drain. Prompt hard-kill
        // at the deadline is the honest behavior; the grace/soft-signal tiers are
        // Unix-only (or the CTRL/WM_CLOSE paths above). Kill-on-drop and the current
        // timings are therefore unchanged for a windowless tree with no CTRL leader:
        // no extra wait is introduced here, exactly as before this WM_CLOSE tier.
        //
        // Report facts for the atomic branch, which bypasses the shared driver: no
        // soft-signal tier exists here (`Unsupported`), the tree was never given a
        // grace window to drain in, and elapsed is the tokio-clock time spent in the
        // synchronous kill/spare below (zero while that clock is paused).
        let started = tokio::time::Instant::now();
        let members_before = job_active_count(self.handle);
        // Snapshot the re-arm generation up front — before the branch — so a
        // `spawn`/`adopt` that re-arms the backstop concurrently with this shutdown
        // wins over the (stale) `request` below. This body does not poll, but the
        // caller's task can migrate across its `.await` and a spawn/adopt on another
        // thread can still interleave between this snapshot and the request; keying
        // the spare to the epoch makes that concurrent re-arm win (the fresh child
        // keeps its kill-on-close backstop), matching the unix backends.
        let epoch = self.skip_drop_kill.begin_shutdown();
        // An already-empty tree "drained" trivially; otherwise the atomic branch
        // never drains softly (there is no soft trigger), so a non-empty tree is
        // either hard-killed (escalate) or spared (!escalate).
        let already_empty = members_before == Some(0);
        let (escalated, result) = if escalate {
            // The immediate kill IS the escalation — unless the tree was already
            // empty, in which case `kill_all` is a no-op and nothing was escalated.
            (!already_empty, self.kill_all())
        } else {
            // Mark Drop to preserve survivors; the latch makes the flag visible
            // whichever thread drops the `Job` (it may differ from the one that
            // ran graceful shutdown, e.g. after a task migrates across `.await`).
            // Keyed to `epoch`, so a concurrent spawn/adopt re-arm wins and this
            // spare no-ops — the fresh child is still killed on job-close.
            self.skip_drop_kill.request(epoch);
            (false, Ok(()))
        };
        let members_after = job_active_count(self.handle);
        result.map(|()| super::graceful::GracefulOutcome {
            soft: super::graceful::SoftDelivery::Unsupported,
            members_before,
            members_after,
            drained: already_empty,
            escalated,
            elapsed: started.elapsed(),
        })
    }

    /// Post-run evidence for the caps this Job Object carries: **`Unknown` on every
    /// capped axis** — a reasoned, measured negative result, deliberately *not*
    /// derived by analogy with the Linux cgroup backend, which has real counters.
    ///
    /// A Job Object simply does not keep a post-mortem record that any of the three
    /// caps this crate applies actually fired. Axis by axis, what was checked and
    /// what it turned out to be worth:
    ///
    /// - **process count** (`ActiveProcessLimit`). The one plausible counter is
    ///   `JOBOBJECT_BASIC_ACCOUNTING_INFORMATION`'s `TotalTerminatedProcesses`,
    ///   documented as "the total number of processes terminated because of a limit
    ///   violation". **Measured on Windows 11 (26200): it stays 0** across both ways
    ///   this cap is actually violated — a fresh child whose
    ///   `AssignProcessToJobObject` is refused because the job is full, and a job
    ///   *member* whose own `CreateProcess` is refused (`ERROR_NOT_ENOUGH_QUOTA`)
    ///   for the same reason. Neither process is ever an accounted member, so
    ///   nothing is counted as terminated; in practice that field tracks the
    ///   end-of-job-time terminations (`JOB_OBJECT_LIMIT_JOB_TIME` /
    ///   `_PROCESS_TIME`), limits this crate never sets. Reporting `NotTripped` off
    ///   a counter that is provably 0 *after a violation that really happened* would
    ///   be a fabricated "no" — the worst failure mode for this report — so the
    ///   honest answer is `Unknown`. (The direct spawn case is not silent either
    ///   way: the caller already gets a spawn error there.)
    /// - **memory** (`JOB_OBJECT_LIMIT_JOB_MEMORY`). This cap does not kill: a
    ///   commit that would exceed it simply *fails* in the child, which then dies
    ///   (or not) by its own error handling — after the fact indistinguishable from
    ///   any other allocation failure. The OS reports it only as a live
    ///   `JOB_OBJECT_MSG_JOB_MEMORY_LIMIT` message on an IO completion port
    ///   associated with the job. Windows also forwards messages from nested jobs,
    ///   so the optional collector reports them separately. (`PeakJobMemoryUsed` is
    ///   **not** a substitute: a high-water mark landing at or near the cap is an
    ///   inference about a boundary, not a record that the cap fired — exactly the
    ///   guess this report refuses to make. It is already exposed, as a
    ///   measurement, by `stats()`'s `peak_memory_bytes`.)
    /// - **CPU** (`JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP`). Nothing at all: the hard
    ///   cap throttles silently and Windows keeps no throttle counter for it (no
    ///   analogue of cgroup `cpu.stat`'s `nr_throttled`). The
    ///   `JOB_OBJECT_MSG_NOTIFICATION_LIMIT` message and
    ///   `JobObjectLimitViolationInformation` belong to the separate *notification*
    ///   limit API — soft limits this crate does not set, and which would again need
    ///   a completion port to mean anything.
    ///
    /// An axis that never carried a cap is `NotTripped` — nothing was capped, so
    /// nothing could fire — which needs no query at all. So this reads nothing from
    /// the OS in any case: no `TerminateJobObject`, no `SetInformationJobObject`,
    /// not even a query. Teardown and kill-on-drop are untouched.
    #[cfg(feature = "limits")]
    pub(crate) fn limit_evidence(&self, capped: CappedAxes) -> LimitEvidence {
        // A capped axis has no post-mortem evidence on this mechanism (see above) —
        // `Unknown`, never a guessed "no". An uncapped one had no cap to fire.
        let verdict = |kind: LimitKind| {
            if capped.has(kind) {
                LimitVerdict::Unknown
            } else {
                LimitVerdict::NotTripped
            }
        };
        LimitEvidence::new(
            verdict(LimitKind::Memory),
            verdict(LimitKind::Processes),
            verdict(LimitKind::Cpu),
        )
    }

    /// The job's own accounting, read back as a [`ProcessGroupStats`] — two
    /// `QueryInformationJobObject` calls, no `SetInformationJobObject` and no
    /// teardown effect, so it is safe to call at any cadence.
    ///
    /// Every number here is the job's, hence whole-tree and cumulative over the
    /// job's life: CPU time and the I/O byte counters include processes that have
    /// already exited (the active count, of course, does not).
    ///
    /// **`peak_process_count` is `None` on this mechanism, and stays that way.** A
    /// Job Object keeps no peak-concurrency counter to read: the accounting block's
    /// `ActiveProcesses` is how many are in the job *now*, `TotalProcesses` how many
    /// have *ever* been assigned to it, and a maximum-at-any-one-time is neither —
    /// the same shape of gap `limit_evidence` (just above, `limits`-gated, hence a
    /// bare span here) reports as `Unknown` rather than guessing at. The
    /// alternative — this backend keeping a running maximum of the
    /// `ActiveProcesses` values its *own* `stats()` calls
    /// happened to see — is deliberately not taken: that number would describe when
    /// the caller sampled, not what the tree did (a burst between two ticks leaves
    /// no trace in it), and presenting it beside kernel counters would make a
    /// sampling artefact look like an OS measurement. A caller who wants exactly
    /// that maximum can take it over a `sample_stats` series, where it is visibly
    /// their own.
    #[cfg(feature = "stats")]
    pub(crate) fn stats(&self) -> io::Result<ProcessGroupStats> {
        // The `BasicAndIo` class returns the basic accounting structure verbatim as
        // its first member, so this is the `Basic` query's data plus the job's
        // `IO_COUNTERS` — one trip into the kernel, not two.
        let mut acct: JOBOBJECT_BASIC_AND_IO_ACCOUNTING_INFORMATION = unsafe { std::mem::zeroed() };
        // SAFETY: out param matches the basic+io accounting info class and its size.
        let ok = unsafe {
            QueryInformationJobObject(
                self.handle,
                JobObjectBasicAndIoAccountingInformation,
                std::ptr::from_mut(&mut acct).cast(),
                std::mem::size_of::<JOBOBJECT_BASIC_AND_IO_ACCOUNTING_INFORMATION>() as u32,
                std::ptr::null_mut(),
            )
        };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        let io_counters = acct.IoInfo;
        let acct = acct.BasicInfo;

        let mut ext: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { std::mem::zeroed() };
        // SAFETY: out param matches the extended-limit info class and its size.
        let ok = unsafe {
            QueryInformationJobObject(
                self.handle,
                JobObjectExtendedLimitInformation,
                std::ptr::from_mut(&mut ext).cast(),
                std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
                std::ptr::null_mut(),
            )
        };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }

        // Job accounting times are in 100-ns units.
        let cpu_100ns = (acct.TotalUserTime as u64).saturating_add(acct.TotalKernelTime as u64);
        Ok(ProcessGroupStats {
            active_process_count: acct.ActiveProcesses as usize,
            total_cpu_time: Some(Duration::from_nanos(cpu_100ns.saturating_mul(100))),
            peak_memory_bytes: Some(ext.PeakJobMemoryUsed as u64),
            // Bytes moved by the job's read/write operations against any target —
            // file, pipe or device — not storage traffic alone.
            io_read_bytes: Some(io_counters.ReadTransferCount),
            io_write_bytes: Some(io_counters.WriteTransferCount),
            // No Job Object counter answers this — see the doc above for what was
            // examined and why a sampled stand-in is refused.
            peak_process_count: None,
        })
    }

    pub(crate) fn mechanism(&self) -> Mechanism {
        Mechanism::JobObject
    }
}

/// Read-only prediction of the [`Mechanism`] a fresh [`Job`] would use on this host,
/// computed **without creating a Job Object or spawning anything** — always a
/// Windows [`Mechanism::JobObject`], so there is nothing to probe and nothing is
/// created. Mirrors [`Job::mechanism`]; backs the public `host_containment()` query.
pub(crate) fn detect_mechanism() -> Mechanism {
    Mechanism::JobObject
}

/// The Job-backed [`GracefulTarget`](crate::sys::graceful::GracefulTarget) for the
/// Windows soft-shutdown tier. It plugs the Job Object into the *same*
/// signal → poll → escalate loop the unix backends drive
/// ([`graceful::run`](crate::sys::graceful::run)):
///
/// - `signal_all` fires both best-effort soft triggers —
///   `GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT, pid)` to each recorded console
///   process-group leader, and `WM_CLOSE` to every top-level window owned by a
///   live job member (the GUI-graceful path);
/// - `is_drained` reads the job's active-process count;
/// - `hard_kill` is `TerminateJobObject` (the escalation fallback).
///
/// It borrows the `Job` (already `Sync`) and a snapshot of the leader pids, so it
/// is automatically `Send + Sync` — no raw handle is carried across the driver's
/// `.await`s.
struct SoftShutdownTarget<'a> {
    job: &'a Job,
    /// Snapshot of the console process-group leader pids at shutdown time.
    leaders: Vec<u32>,
}

impl super::graceful::GracefulTarget for SoftShutdownTarget<'_> {
    fn signal_all(&self, _signal: i32) -> super::graceful::SoftDelivery {
        // Windows delivers a console CTRL_BREAK / a window WM_CLOSE, not a POSIX
        // signal — the raw `signal` number (SIGTERM/`timeout_signal`) is meaningless
        // here and ignored. Both are best-effort soft triggers: a console-group
        // leader gets CTRL_BREAK, a windowed member gets WM_CLOSE. Whatever ignores
        // its trigger rides the grace to the `hard_kill` (TerminateJobObject)
        // fallback. Both fire (no short-circuit); the counts they return classify
        // the delivery for the report — at least one live target reached is `Sent`,
        // none reached (the leaders/windows vanished since the branch check) is
        // `Failed`.
        let ctrl = ctrl_break_live_leaders(&self.leaders, self.job.handle);
        let windows = close_member_windows(self.job.handle);
        if ctrl + windows > 0 {
            super::graceful::SoftDelivery::Sent
        } else {
            super::graceful::SoftDelivery::Failed
        }
    }

    fn is_drained(&self) -> bool {
        job_is_drained(self.job.handle)
    }

    fn alive_count(&self) -> Option<usize> {
        // The whole tree's live members (the job's active-process count), matching
        // `members()`; `None` if the accounting query fails, the same fail-safe
        // `is_drained` applies (there mapped to "not drained").
        job_active_count(self.job.handle)
    }

    fn hard_kill(&self) -> io::Result<()> {
        self.job.kill_all()
    }
}

/// Send `GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT, pid)` to each recorded console
/// process-group leader that is STILL a live member of `job`, returning the number
/// actually signalled.
///
/// CTRL_BREAK is chosen over CTRL_C deliberately: a process can disable CTRL_C for
/// its group (and `CREATE_NEW_PROCESS_GROUP` does so by default), but CTRL_BREAK is
/// always deliverable. Best-effort — a delivery failure is swallowed; the count is
/// used only to tell whether the group HAD a CTRL-capable member (so a bare
/// `signal(Int/Term)` can report `Unsupported` when it did not).
fn ctrl_break_live_leaders(leaders: &[u32], job: HANDLE) -> usize {
    let mut signalled = 0;
    for &pid in leaders {
        // Skip a pid that is not a live member of THIS job (see
        // `ctrl_break_leader_is_live`): a zero pid would target EVERY process
        // sharing our console, and a gone/recycled leader could divert the event
        // onto a stranger's group.
        if !ctrl_break_leader_is_live(pid, job) {
            continue;
        }
        // SAFETY: a console control event to a process group id; a delivery failure
        // (no shared console, the leader just exited) is swallowed — the poll
        // observes the drain, and the `hard_kill` fallback covers a child that never
        // received it.
        unsafe {
            GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT, pid);
        }
        signalled += 1;
    }
    signalled
}

/// Whether a recorded console-CTRL leader `pid` is STILL a live member of `job`
/// — the recycle-safe predicate the soft-stop paths share so "which leader
/// counts as reachable" never drifts between the side-effect-free capability
/// probe (`Job::soft_stop_scope`) and the actual
/// `GenerateConsoleCtrlEvent` delivery ([`ctrl_break_live_leaders`]).
///
/// A **zero** pid reads false: it is never a real recorded leader, and
/// `GenerateConsoleCtrlEvent(_, 0)` would otherwise target every process sharing
/// this console (including us). A **gone / recycled / access-denied** pid also
/// reads false — `IsProcessInJob` fails safe (a non-member reads "not a member")
/// — so neither path is ever diverted onto an unrelated process's group (mirrors
/// the suspend/resume C13 recycle discipline).
fn ctrl_break_leader_is_live(pid: u32, job: HANDLE) -> bool {
    pid != 0 && process_is_in_job(pid, job)
}

/// Whether a recorded-leader snapshot contains at least one live member of this
/// job. Capability reporting and graceful-teardown branching share this helper so
/// they cannot drift on which stale/recycled pids count as a reachable soft tier.
fn has_live_ctrl_break_leader(leaders: &[u32], job: HANDLE) -> bool {
    leaders
        .iter()
        .any(|&pid| ctrl_break_leader_is_live(pid, job))
}

/// Drives the [`EnumWindows`] top-level-window walk for the GUI-graceful tier: the
/// job whose members' windows are the target, whether to actually POST `WM_CLOSE`
/// (vs merely detect one), and a running count of matched member windows.
struct MemberWindowScan {
    job: HANDLE,
    /// `true`: post `WM_CLOSE` to each matched member window. `false`: only count
    /// (the side-effect-free "does a windowed member exist?" probe).
    close: bool,
    /// Number of top-level windows found owned by a live member of `job`.
    matched: usize,
}

/// The [`EnumWindows`] callback: for one top-level window, post `WM_CLOSE` (or, in
/// probe mode, just count) iff its owning process is a live member of the job
/// carried in `lparam`. Always returns `TRUE` to visit every top-level window.
///
/// SAFETY: registered only by [`scan_member_windows`], which passes a valid
/// `&mut MemberWindowScan` as `lparam` and drives the enumeration synchronously, so
/// the pointer is live for every callback.
unsafe extern "system" fn scan_member_window(hwnd: HWND, lparam: LPARAM) -> BOOL {
    // SAFETY: `lparam` is the `&mut MemberWindowScan` pointer `scan_member_windows`
    // handed to `EnumWindows`; it stays borrowed for the whole synchronous
    // enumeration, so the reference is valid for every callback.
    let ctx = unsafe { &mut *(lparam as *mut MemberWindowScan) };
    let mut pid: u32 = 0;
    // SAFETY: `hwnd` is a valid top-level window handle supplied by `EnumWindows`;
    // `pid` is an owned out-param.
    unsafe { GetWindowThreadProcessId(hwnd, &mut pid) };
    // Recycle-safe, mirroring the CTRL_BREAK / suspend-resume C13 discipline: only
    // touch a window whose owner is STILL a live member of THIS job. A window whose
    // owner exited — its pid perhaps recycled by a stranger sharing our desktop —
    // fails `process_is_in_job`, so a `WM_CLOSE` never lands on an unrelated app's
    // window.
    if pid != 0 && process_is_in_job(pid, ctx.job) {
        ctx.matched += 1;
        if ctx.close {
            // SAFETY: POST (never Send) a close request to a valid window, so a hung
            // window cannot block us. A delivery failure is swallowed — the grace
            // poll observes the drain and the `TerminateJobObject` fallback covers a
            // window that ignores the request.
            unsafe {
                PostMessageW(hwnd, WM_CLOSE, 0, 0);
            }
        }
    }
    // Continue the enumeration (TRUE) to the next top-level window.
    1
}

/// Walk every top-level window on this desktop, applying [`scan_member_window`] to
/// each. Returns the count of windows owned by a live member of `job`; in
/// `close = true` mode each such window is also sent `WM_CLOSE`.
fn scan_member_windows(job: HANDLE, close: bool) -> usize {
    let mut ctx = MemberWindowScan {
        job,
        close,
        matched: 0,
    };
    // SAFETY: `scan_member_window` is a valid `WNDENUMPROC`; `&mut ctx` is passed as
    // the callback `lparam` and stays borrowed for the whole synchronous call. A 0
    // return from `EnumWindows` (no windows, or an internal stop) is not an error
    // here — `ctx.matched` is authoritative.
    unsafe {
        EnumWindows(
            Some(scan_member_window),
            std::ptr::from_mut(&mut ctx) as LPARAM,
        );
    }
    ctx.matched
}

/// Post `WM_CLOSE` to every top-level window owned by a live member of `job`,
/// returning the number of windows messaged.
///
/// Best-effort GUI-graceful trigger: a windowed child (Electron app, desktop tool,
/// windowed service) receives no console CTRL event, so `WM_CLOSE` is the only soft
/// "please close" it can act on before the `TerminateJobObject` fallback.
/// `PostMessageW` (never `SendMessageW`) is used so a hung window can never block
/// teardown. A return of 0 means the job has no windowed member right now — the
/// caller keeps the prompt hard-kill behavior (no grace wait is introduced for a
/// windowless tree).
fn close_member_windows(job: HANDLE) -> usize {
    scan_member_windows(job, true)
}

/// Whether any top-level window is owned by a live member of `job` — the
/// side-effect-free probe [`Job::graceful_shutdown`](Job::graceful_shutdown) uses to
/// decide whether a GUI-graceful drain is even possible (and thus whether to drive
/// the grace loop) before its target's `signal_all` posts the actual `WM_CLOSE`.
fn job_has_windowed_member(job: HANDLE) -> bool {
    scan_member_windows(job, false) > 0
}

/// The job's live active-process count (the whole tree), or `None` if the
/// accounting query fails (a torn-down handle, a transient error). The single
/// membership primitive behind both [`job_is_drained`] (drained ⟺ `Some(0)`) and
/// the graceful teardown report's before/after member counts — so the drain check
/// and the reported counts always read the same `ActiveProcesses` field.
fn job_active_count(handle: HANDLE) -> Option<usize> {
    let mut acct: JOBOBJECT_BASIC_ACCOUNTING_INFORMATION = unsafe { std::mem::zeroed() };
    // SAFETY: out param matches the accounting info class and its size.
    let ok = unsafe {
        QueryInformationJobObject(
            handle,
            JobObjectBasicAccountingInformation,
            std::ptr::from_mut(&mut acct).cast(),
            std::mem::size_of::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>() as u32,
            std::ptr::null_mut(),
        )
    };
    (ok != 0).then_some(acct.ActiveProcesses as usize)
}

/// Whether the job has fully drained — no process is still active in it.
///
/// Best-effort: a failed query (a torn-down handle, a transient error) reports
/// "not drained" so the driver keeps waiting and then takes its escalation
/// (`TerminateJobObject`) / spare decision at the deadline, never a premature
/// "drained" that would skip the fallback kill.
fn job_is_drained(handle: HANDLE) -> bool {
    job_active_count(handle) == Some(0)
}

/// Whether the process behind `handle` has already exited —
/// `GetExitCodeProcess` reports an exit code other than `STILL_ACTIVE` (259).
/// A *live* process always reports `STILL_ACTIVE`, so this never false-positives
/// a live child as exited. The only ambiguity is a child that genuinely exited
/// with code 259: it reads as "still active", so `adopt` surfaces the assign
/// error for it rather than the nothing-to-contain `Ok` — an acceptable rarity.
#[cfg(feature = "process-control")]
fn process_has_exited(handle: HANDLE) -> bool {
    const STILL_ACTIVE: u32 = 259;
    let mut code: u32 = 0;
    // SAFETY: `handle` is a valid process handle borrowed from the live `Child`.
    let ok = unsafe { GetExitCodeProcess(handle, &mut code) };
    ok != 0 && code != STILL_ACTIVE
}

/// Reaps a freshly-spawned, not-yet-contained child if [`Job::spawn`] unwinds
/// (an early `Err` or a panic) before the child is assigned to the job. Until
/// containment succeeds the child — created `CREATE_SUSPENDED` — is reachable by
/// nothing that would reap it, so dropping it un-disarmed would leak a suspended
/// orphan. [`disarm`](Self::disarm) hands the child back once it is contained,
/// after which the job's kill-on-close owns teardown.
struct UncontainedChildGuard {
    // `None` only after `disarm` has taken the child.
    child: Option<Child>,
}

impl UncontainedChildGuard {
    fn arm(child: Child) -> Self {
        Self { child: Some(child) }
    }

    /// Borrow the guarded child (present from `arm` until `disarm`). Used to read
    /// the child's `id()`/`raw_handle()` while the reaper is armed.
    fn child(&self) -> &Child {
        self.child
            .as_ref()
            .expect("the guarded child is present until disarm")
    }

    /// Containment succeeded: stop guarding and return the child unharmed.
    fn disarm(mut self) -> Child {
        self.child
            .take()
            .expect("the guarded child is taken exactly once")
    }
}

impl Drop for UncontainedChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            // Best-effort: `start_kill` issues `TerminateProcess` on the
            // suspended child; dropping the `Child` then closes its handle. This
            // is the same kill the explicit error paths used to do inline, now
            // also covering an unwind.
            let _ = child.start_kill();
        }
    }
}

/// Resume every thread of the freshly-contained child. A child spawned
/// `CREATE_SUSPENDED` has exactly one thread (its primary), but std/tokio surface
/// only the process handle, never the `PROCESS_INFORMATION` thread handle
/// `CreateProcess` returned — so the thread has to be *found* before it can be
/// resumed.
///
/// Two ways to find it, in cost order (T-244):
///
/// 1. `ntdll!NtGetNextThread`, which walks the threads of **one** process from
///    its process handle. Measured on a 514-process / 7761-thread Windows 11
///    host: a few microseconds.
/// 2. The `TH32CS_SNAPTHREAD` ToolHelp snapshot, the only *documented* way to map
///    a pid to its thread ids — but the snapshot is **system-wide** (the pid
///    argument is documented as ignored for thread lists), so it materialises
///    every thread on the machine to find the one we just created. Measured on
///    the same host: **74 ms**, roughly 3.3x the cost of the `CreateProcess`
///    call it follows, and the single dominant consumer of ProcessKit's fixed
///    Windows start cost. `benches/win_spawn_phases.rs` reproduces both numbers.
///
/// The snapshot is kept as the fallback, so an unavailable or uncooperative
/// entry point costs performance and nothing else. Containment is unaffected
/// either way: this runs *after* `AssignProcessToJobObject` has succeeded, and
/// the child stays suspended (and reaped by `UncontainedChildGuard`) if both
/// paths fail.
fn resume_process_threads(pid: u32, process: HANDLE) -> io::Result<()> {
    if resume_process_threads_direct(process) {
        return Ok(());
    }
    resume_process_threads_via_snapshot(pid)
}

/// `ntdll!NtGetNextThread` — enumerate the threads of one process directly from
/// its handle.
///
/// Undocumented but exported since Windows Vista, and the only way to reach a
/// specific process's threads without materialising every thread on the machine.
/// Deliberately resolved at runtime rather than link-imported: a missing export
/// must degrade to the snapshot walk, never keep the process from starting.
type NtGetNextThread = unsafe extern "system" fn(
    process: HANDLE,
    thread: HANDLE,
    desired_access: u32,
    handle_attributes: u32,
    flags: u32,
    new_thread: *mut HANDLE,
) -> i32;

/// `ntdll.dll`, NUL-terminated UTF-16 for `GetModuleHandleW`.
const NTDLL_UTF16: &[u16] = &[
    b'n' as u16,
    b't' as u16,
    b'd' as u16,
    b'l' as u16,
    b'l' as u16,
    b'.' as u16,
    b'd' as u16,
    b'l' as u16,
    b'l' as u16,
    0,
];

/// Resolve `ntdll!NtGetNextThread` once per process. `None` means "unavailable —
/// use the snapshot", and is cached just like a hit so a host without the export
/// pays the failed lookup once rather than per spawn.
fn nt_get_next_thread() -> Option<NtGetNextThread> {
    static ENTRY: std::sync::OnceLock<Option<NtGetNextThread>> = std::sync::OnceLock::new();
    *ENTRY.get_or_init(|| {
        // SAFETY: `ntdll.dll` is mapped into every Win32 process before any user
        // code runs. `GetModuleHandleW` takes no reference on the module, so the
        // returned handle needs no release and stays valid for the process
        // lifetime (ntdll is never unloaded).
        let ntdll = unsafe { GetModuleHandleW(NTDLL_UTF16.as_ptr()) };
        if ntdll.is_null() {
            return None;
        }
        // SAFETY: `ntdll` is a live module handle and the name is a
        // NUL-terminated ASCII literal.
        let symbol =
            unsafe { GetProcAddress(ntdll, c"NtGetNextThread".to_bytes_with_nul().as_ptr()) };
        symbol.map(|symbol| {
            // SAFETY: the resolved export has exactly this signature (it is
            // stable across every Windows release that exports it), and ntdll
            // stays mapped for the process lifetime so the pointer never
            // dangles.
            unsafe {
                std::mem::transmute::<unsafe extern "system" fn() -> isize, NtGetNextThread>(symbol)
            }
        })
    })
}

/// Resume the child's threads through `NtGetNextThread`. Reports whether at
/// least one thread was actually resumed; anything else (no export, a refused
/// enumeration, a `ResumeThread` failure) reports `false` so the caller can fall
/// back to the documented snapshot walk. Over-resuming is harmless — the shared
/// [`resume_thread_handle`] stops as soon as the suspend count reaches zero — so
/// the fallback is safe even after a partially-applied fast path.
fn resume_process_threads_direct(process: HANDLE) -> bool {
    let Some(next_thread) = nt_get_next_thread() else {
        return false;
    };
    let mut resumed = false;
    walk_process_threads(next_thread, process, THREAD_SUSPEND_RESUME, |thread| {
        resumed |= resume_thread_handle(thread).is_ok();
    });
    resumed
}

/// Visit each thread while its handle is live and return the final NTSTATUS.
fn walk_process_threads(
    next_thread: NtGetNextThread,
    process: HANDLE,
    access: u32,
    mut visit: impl FnMut(HANDLE),
) -> i32 {
    // The enumeration cursor: `null` asks for the first thread, and each later
    // call passes the handle the previous one returned. Every returned handle is
    // ours to close, which happens on the following iteration — after it has
    // been consumed as the cursor.
    let mut cursor: HANDLE = std::ptr::null_mut();
    loop {
        let mut thread: HANDLE = std::ptr::null_mut();
        // SAFETY: the process handle has query access. The cursor is null or
        // the previous thread handle, and the output pointer is writable.
        let status = unsafe { next_thread(process, cursor, access, 0, 0, &mut thread) };
        if !cursor.is_null() {
            // SAFETY: obtained from a previous NtGetNextThread call; closed once.
            // Every path below either overwrites `cursor` with the freshly
            // returned handle or leaves the loop, so the closed value is never
            // passed to a second call.
            unsafe { CloseHandle(cursor) };
        }
        if status < 0 || thread.is_null() {
            return status;
        }
        visit(thread);
        cursor = thread;
    }
}

#[cfg(feature = "process-control")]
fn walk_member_process(
    next: NtGetNextThread,
    pid: u32,
    job: HANDLE,
    suspend: bool,
) -> io::Result<()> {
    let process = match QueryProcessHandle::open_with_access(pid, PROCESS_QUERY_INFORMATION) {
        Ok(process) => process,
        // The member exited between listing the job and opening its handle.
        Err(e) if e.raw_os_error() == Some(ERROR_INVALID_PARAMETER as i32) => return Ok(()),
        Err(e) => return Err(e),
    };
    if !process.is_in_job(job)? {
        return Ok(());
    }

    let mut last_error = None;
    let status = walk_process_threads(
        next,
        process.as_raw(),
        THREAD_SUSPEND_RESUME | THREAD_SYNCHRONIZE,
        |thread| {
            if let Err(err) = suspend_or_resume_handle(thread, suspend) {
                last_error = Some(err);
            }
        },
    );
    if status != STATUS_NO_MORE_ENTRIES {
        return Err(io::Error::other(format!(
            "NtGetNextThread failed for process {pid} with NTSTATUS {status:#x}"
        )));
    }
    last_error.map_or(Ok(()), Err)
}

/// The documented fallback: find the child's threads in a system-wide
/// `TH32CS_SNAPTHREAD` snapshot. See [`resume_process_threads`] for why this is
/// no longer the first choice.
fn resume_process_threads_via_snapshot(pid: u32) -> io::Result<()> {
    let snapshot = ToolhelpThreadSnapshot::open()?;
    resume_process_threads_via_cursor(pid, snapshot, resume_thread)
}

/// Apply the launch-path resume operation to the matching entries from a
/// ToolHelp cursor. A cursor failure has priority over an earlier per-thread
/// failure because it proves that some matching threads were never attempted.
fn resume_process_threads_via_cursor<C, F>(
    pid: u32,
    mut cursor: C,
    mut operation: F,
) -> io::Result<()>
where
    C: ThreadSnapshotCursor,
    F: FnMut(u32) -> io::Result<()>,
{
    let mut resumed = 0u32;
    let mut last_err = None;
    while let Some(entry) = cursor.next_entry()? {
        if entry.owner_process_id == pid {
            match operation(entry.thread_id) {
                Ok(()) => resumed += 1,
                Err(err) => last_err = Some(err),
            }
        }
    }

    if resumed == 0 {
        return Err(last_err
            .unwrap_or_else(|| io::Error::other("no thread found to resume the contained child")));
    }
    Ok(())
}

/// Resume a single thread by id (decrement its suspend count).
fn resume_thread(tid: u32) -> io::Result<()> {
    // SAFETY: opens the thread by id; returns null on failure.
    let thread = unsafe { OpenThread(THREAD_SUSPEND_RESUME, 0, tid) };
    if thread.is_null() {
        return Err(io::Error::last_os_error());
    }
    let result = resume_thread_handle(thread);
    // SAFETY: handle came from OpenThread; closed exactly once.
    unsafe { CloseHandle(thread) };
    result
}

/// Resume a still-open thread handle until its suspend count reaches zero.
/// Shared by ordinary spawn's snapshot walk and ConPTY's direct primary-thread
/// handle so their nested-suspend behavior cannot drift apart.
fn resume_thread_handle(thread: HANDLE) -> io::Result<()> {
    loop {
        // SAFETY: the caller supplies a still-open thread handle with resume
        // rights; `u32::MAX` is the documented failure sentinel.
        let previous = unsafe { ResumeThread(thread) };
        if previous == u32::MAX {
            return Err(io::Error::last_os_error());
        }
        if previous <= 1 {
            return Ok(()); // previous 1 → now running; 0 → already running
        }
    }
}

/// Suspend (increment) or resume (decrement) a single thread's suspend count.
///
/// `job` is the job whose members are being walked; it backs the pid-recycle
/// membership re-check (C13) below.
#[cfg(feature = "process-control")]
fn suspend_or_resume_thread(
    tid: u32,
    expected_pid: u32,
    job: HANDLE,
    suspend: bool,
) -> io::Result<()> {
    // Also request QUERY access so we can confirm the thread's owner below (C11).
    // SAFETY: opens the thread by id; returns null on failure (e.g. exited).
    let thread = unsafe {
        OpenThread(
            THREAD_SUSPEND_RESUME | THREAD_QUERY_LIMITED_INFORMATION | THREAD_SYNCHRONIZE,
            0,
            tid,
        )
    };
    if thread.is_null() {
        let err = io::Error::last_os_error();
        // A STALE tid — a thread that exited between the system-wide snapshot and
        // this open — fails `ERROR_INVALID_PARAMETER` and is *vacuously*
        // suspended/resumed, so swallow it: one churning thread must not fail the
        // whole job suspend/resume. ANY OTHER open failure (e.g.
        // `ERROR_ACCESS_DENIED` on a live but protected thread) is genuine and IS
        // reported — a live thread is never silently left suspended.
        if err.raw_os_error() == Some(ERROR_INVALID_PARAMETER as i32) {
            return Ok(());
        }
        return Err(err);
    }
    // C11: the system-wide thread snapshot named this tid as owned by a member
    // process, but a tid can be **recycled** between the snapshot and this open —
    // to a thread of an entirely different process. Verify the live owner before
    // touching it, so a suspend/resume never lands on a foreign process's thread.
    // SAFETY: valid thread handle from OpenThread; returns 0 on failure.
    let owner = unsafe { GetProcessIdOfThread(thread) };
    if owner != expected_pid {
        // Recycled (or unqueryable) — not our member's thread; leave it alone.
        // SAFETY: handle came from OpenThread; closed exactly once.
        unsafe { CloseHandle(thread) };
        return Ok(());
    }
    // C13: the owner check above only proves the thread belongs to `expected_pid`
    // *now* — but `expected_pid` itself may be a **recycled** pid. Between
    // `job_member_pids` (member snapshot) and the thread snapshot, a member
    // (typically a handle-less grandchild) can exit and its pid be reused by a
    // FOREIGN process X; X's threads then surface under a pid still in `members`,
    // and the C11 owner check passes because X genuinely owns them — so a bare
    // owner check would `SuspendThread` all of X's threads, freezing (and later
    // decrementing the suspend count of) an unrelated process. Close that window
    // by confirming the owner is STILL a member of THIS job before touching the
    // thread. Fail-safe: any failure to open the process or query membership is
    // treated as "not our member", so an uncertain result never suspends/resumes
    // a foreign thread.
    let result = if process_is_in_job(owner, job) {
        suspend_or_resume_handle(thread, suspend)
    } else {
        Ok(())
    };
    // SAFETY: handle came from OpenThread and is closed once.
    unsafe { CloseHandle(thread) };
    result
}

#[cfg(feature = "process-control")]
fn suspend_or_resume_handle(thread: HANDLE, suspend: bool) -> io::Result<()> {
    // SAFETY: valid thread handle; both calls signal failure with `u32::MAX`.
    let prev = unsafe {
        if suspend {
            SuspendThread(thread)
        } else {
            ResumeThread(thread)
        }
    };
    if prev != u32::MAX {
        return Ok(());
    }
    let err = io::Error::last_os_error();
    // A thread can exit after enumeration. Only its signaled handle proves exit.
    if err.raw_os_error() == Some(ERROR_ACCESS_DENIED as i32)
        // SAFETY: both walks request SYNCHRONIZE and keep the handle open.
        && unsafe { WaitForSingleObject(thread, 0) } == WAIT_OBJECT_0
    {
        return Ok(());
    }
    Err(err)
}

/// Whether the process named by `pid` is currently a member of `job` — the
/// pid-recycle guard (C13) shared by the process-control suspend/resume walk and
/// the opt-in console-CTRL teardown's per-leader signal check.
///
/// Fail-safe by construction: a failure to open the process (gone, denied) or to
/// query membership yields `false`, i.e. "treat as NOT our member". A false
/// negative merely skips a suspend/resume for one thread, or a CTRL_BREAK for one
/// leader (both best-effort, with a `TerminateJobObject` backstop), whereas a
/// false positive would freeze a foreign process or divert a console event onto a
/// stranger's group — so uncertainty must resolve to "leave it alone".
///
/// The query handle is owned by an RAII wrapper so every early return and every
/// successful query closes the process reference exactly once.
fn process_is_in_job(pid: u32, job: HANDLE) -> bool {
    QueryProcessHandle::open(pid)
        .and_then(|process| process.is_in_job(job))
        .unwrap_or(false)
}

/// Enumerate the pids currently assigned to the job.
///
/// Best-effort snapshot: a process created or reaped during the query may be
/// briefly missing or present. The pid list is a variable-length struct (a
/// two-`u32` header followed by an inline `usize` array), so query into a
/// `u64`-backed buffer (alignment ≥ the struct's) and grow on `ERROR_MORE_DATA`.
#[cfg(feature = "process-control")]
fn job_member_pids(handle: HANDLE) -> io::Result<Vec<u32>> {
    // Seed generously so the common case is a single query.
    let mut cap: usize = 64;
    loop {
        let bytes = std::mem::size_of::<JOBOBJECT_BASIC_PROCESS_ID_LIST>()
            + cap.saturating_sub(1) * std::mem::size_of::<usize>();
        // u64 alignment (8) ≥ the struct's (usize) on every Windows target, so
        // casting the buffer to the struct pointer below is sound.
        let mut buf = vec![0u64; bytes.div_ceil(std::mem::size_of::<u64>())];
        // SAFETY: `buf` spans at least `bytes` writable bytes, the info class
        // matches the out-struct, and the size is passed explicitly.
        let ok = unsafe {
            QueryInformationJobObject(
                handle,
                JobObjectBasicProcessIdList,
                buf.as_mut_ptr().cast(),
                bytes as u32,
                std::ptr::null_mut(),
            )
        };
        let list = buf.as_ptr().cast::<JOBOBJECT_BASIC_PROCESS_ID_LIST>();
        if ok == 0 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() == Some(ERROR_MORE_DATA as i32) {
                // The header is populated even when the list didn't fit — size
                // the retry from it (with headroom for races), and make sure we
                // always grow so the loop can't spin in place.
                // SAFETY: on ERROR_MORE_DATA the fixed header fields are valid.
                let assigned = unsafe { (*list).NumberOfAssignedProcesses } as usize;
                cap = assigned.max(cap).saturating_mul(2);
                continue;
            }
            return Err(err);
        }
        // SAFETY: a successful query wrote the header and `NumberOfProcessIdsInList`
        // pids contiguously from `ProcessIdList[0]`, all within `bytes`.
        let n = unsafe { (*list).NumberOfProcessIdsInList } as usize;
        // SAFETY: a successful query wrote `n` pids starting at `ProcessIdList[0]`.
        // `addr_of!` avoids creating a reference to the `[ULONG_PTR;1]` field
        // (which would have incorrect provenance for the out-of-bounds elements),
        // taking the raw address of its first element directly instead.
        // `ProcessIdList[0]` is always within the struct definition (the field
        // is declared as a 1-element array), so `addr_of!` is valid even when
        // `n == 0`; `from_raw_parts(ptr, 0)` is a zero-length slice, which is
        // always sound for any non-null aligned pointer.
        let ids =
            unsafe { std::slice::from_raw_parts(std::ptr::addr_of!((*list).ProcessIdList[0]), n) };
        return Ok(ids.iter().map(|&pid| pid as u32).collect());
    }
}

/// A system-wide `pid -> (ppid, image name)` map from one `Toolhelp32` process
/// snapshot — the source of [`members_info`](Job::members_info)'s parent-pid and
/// executable-name fields (neither is obtainable per-pid without ntdll, so one
/// snapshot is both cheaper and the only way to get the parent pid).
///
/// Best-effort, like the thread walk in [`for_each_member_thread`](Job::for_each_member_thread):
/// a process created or reaped during the walk may be briefly present or missing.
/// `Err` covers an inability to create or completely enumerate the snapshot — a
/// genuine inability to read all metadata, which the caller surfaces rather than
/// reporting a populated job as empty.
#[cfg(feature = "process-control")]
fn snapshot_process_metadata() -> io::Result<std::collections::HashMap<u32, (u32, String)>> {
    #[cfg(test)]
    if let Some(code) = INJECTED_PROCESS_SNAPSHOT_ERROR.with(|injected| injected.replace(None)) {
        return Err(io::Error::from_raw_os_error(code));
    }

    let snapshot = ToolhelpProcessSnapshot::open()?;
    collect_process_metadata(snapshot)
}

#[cfg(feature = "process-control")]
fn collect_process_metadata<C: ProcessSnapshotCursor>(
    mut cursor: C,
) -> io::Result<std::collections::HashMap<u32, (u32, String)>> {
    let mut map = std::collections::HashMap::new();
    while let Some(entry) = cursor.next_entry()? {
        map.insert(
            entry.process_id,
            (entry.parent_process_id, entry.executable),
        );
    }
    Ok(map)
}

/// A process query handle opened by process id.
/// Keeping this ownership in one RAII type closes the handle on every return
/// path of the identity, metrics, and process-control readers.
struct QueryProcessHandle(HANDLE);

impl QueryProcessHandle {
    fn is_in_job(&self, job: HANDLE) -> io::Result<bool> {
        let mut in_job = 0;
        // SAFETY: both handles are live and the output is writable.
        if unsafe { IsProcessInJob(self.as_raw(), job, &mut in_job) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(in_job != 0)
    }

    fn open(pid: u32) -> io::Result<Self> {
        Self::open_with_access(pid, PROCESS_QUERY_LIMITED_INFORMATION)
    }

    fn open_with_access(pid: u32, access: u32) -> io::Result<Self> {
        // SAFETY: OpenProcess takes scalar arguments and returns null on failure.
        let handle = unsafe { OpenProcess(access, 0, pid) };
        if handle.is_null() {
            Err(io::Error::last_os_error())
        } else {
            Ok(Self(handle))
        }
    }

    fn as_raw(&self) -> HANDLE {
        self.0
    }
}

impl Drop for QueryProcessHandle {
    fn drop(&mut self) {
        // SAFETY: this wrapper is the sole owner of the handle returned by
        // `OpenProcess`, so it closes that handle exactly once.
        unsafe { CloseHandle(self.0) };
    }
}

/// Read a process's creation, kernel, and user CPU `FILETIME`s in one place.
/// `None` means `GetProcessTimes` failed for the still-valid query handle.
#[cfg(any(feature = "stats", feature = "process-control"))]
fn process_times(handle: HANDLE) -> Option<(FILETIME, FILETIME, FILETIME)> {
    let mut creation = FILETIME {
        dwLowDateTime: 0,
        dwHighDateTime: 0,
    };
    let mut exit = creation;
    let mut kernel = creation;
    let mut user = creation;
    // SAFETY: valid process handle; all four out params are owned locals.
    let ok = unsafe { GetProcessTimes(handle, &mut creation, &mut exit, &mut kernel, &mut user) };
    (ok != 0).then_some((creation, kernel, user))
}

/// The process-creation `FILETIME` of `pid` as its raw
/// [`MemberInfo`] start-time token (100-ns units since
/// 1601-01-01 UTC), or `None` if the process is gone / unqueryable. Fixed at spawn
/// and never reused within a boot, so it tells a recycled pid apart from the
/// original. (The `stats`-gated [`process_identity`] wraps the same read in a
/// `ProcIdentity`; this returns the bare token for the `process-control` snapshot,
/// which has no `stats` dependency.)
#[cfg(feature = "process-control")]
fn process_start_time(pid: u32) -> Option<u64> {
    let handle = QueryProcessHandle::open(pid).ok()?;
    creation_time_units(handle.as_raw())
}

/// Read a live process's creation `FILETIME` as its raw 100-ns identity token
/// from an already-open query-limited `handle`. `None` if `GetProcessTimes` fails.
///
/// The [`process_times`] read and [`filetime_units`] decode are shared by
/// [`process_start_time`], [`process_info`], and the `stats` readers, so no
/// consumer can decode the creation time differently from the others.
#[cfg(feature = "process-control")]
fn creation_time_units(handle: HANDLE) -> Option<u64> {
    process_times(handle).map(|(creation, _, _)| filetime_units(creation))
}

/// Identity + best-effort metadata for an **arbitrary** pid — the Windows backend
/// of the standalone [`process_info`](crate::process_info) query.
///
/// `OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION)` is the existence-and-permission
/// oracle: it is the least-privilege query right, grantable across sessions and
/// integrity levels for ordinary processes, so a **null** handle means either the
/// pid does not exist (`ERROR_INVALID_PARAMETER` → `Ok(None)`, an honest negative)
/// or the caller may not query it — a protected / higher-integrity process such as
/// an anti-malware PPL or the `System` process (any other failure, notably
/// `ERROR_ACCESS_DENIED` → `Err`, never a false "dead"). A handle in hand means the
/// process exists and is queryable; its creation `FILETIME` start-time token is
/// read (via [`creation_time_units`]) while the handle is still held.
///
/// Parent pid and image name then come from one system-wide `Toolhelp32` snapshot
/// (the same source [`members_info`](Job::members_info) uses — no per-pid Win32 API
/// yields the parent pid without ntdll); a pid absent from that even-later snapshot
/// vanished in the window and keeps those two fields `None`, while the start time —
/// read above while the process was demonstrably alive — still stands (the honest
/// per-field `Option` contract).
#[cfg(feature = "process-control")]
pub(crate) fn process_info(pid: u32) -> io::Result<Option<MemberInfo>> {
    let handle = match QueryProcessHandle::open(pid) {
        Ok(handle) => handle,
        Err(err) => {
            // `ERROR_INVALID_PARAMETER` is the sole "no such pid" answer — a negative
            // result, not an error. Every other failure (`ERROR_ACCESS_DENIED` on a
            // protected process, …) leaves existence undetermined, so it surfaces as
            // `Err` and is never read as "dead".
            if err.raw_os_error() == Some(ERROR_INVALID_PARAMETER as i32) {
                return Ok(None);
            }
            return Err(err);
        }
    };
    let start_time = creation_time_units(handle.as_raw());
    drop(handle);
    // A member absent from the snapshot exited in this later window — keep the
    // record (start time above still stands), with ppid/exe honestly `None`.
    let (ppid, exe) = match snapshot_process_metadata()?.get(&pid) {
        Some((ppid, exe)) => (Some(*ppid), Some(exe.clone())),
        None => (None, None),
    };
    Ok(Some(MemberInfo::new(pid, ppid, exe, start_time)))
}

/// A FILETIME as its raw 64-bit 100-ns unit count (high/low halves combined).
/// The process-creation FILETIME serves as the [`ProcIdentity`] anchor (the
/// `stats` metrics gate) and as the [`MemberInfo`] start-time
/// token (the `process-control` snapshot), compared directly in these units;
/// [`filetime_nanos`] scales the CPU-time FILETIMEs to ns.
#[cfg(any(feature = "stats", feature = "process-control"))]
fn filetime_units(ft: FILETIME) -> u64 {
    ((ft.dwHighDateTime as u64) << 32) | ft.dwLowDateTime as u64
}

/// Combine a FILETIME (100-ns units) into nanoseconds.
#[cfg(feature = "stats")]
fn filetime_nanos(ft: FILETIME) -> u64 {
    filetime_units(ft).saturating_mul(100)
}

/// Job rates use total CPU capacity. `available_parallelism` can report only
/// one processor group, making the hard cap too high on multi-group hosts.
#[cfg(feature = "limits")]
fn cpu_rate_control(cores: f64) -> io::Result<JOBOBJECT_CPU_RATE_CONTROL_INFORMATION> {
    // SAFETY: ALL_PROCESSOR_GROUPS requests the system-wide active processor count.
    let cpus = unsafe { GetActiveProcessorCount(ALL_PROCESSOR_GROUPS) };
    if cpus == 0 {
        return Err(limit_application_error(
            LimitKind::Cpu,
            io::Error::last_os_error(),
        ));
    }
    let mut cpu = JOBOBJECT_CPU_RATE_CONTROL_INFORMATION {
        ControlFlags: JOB_OBJECT_CPU_RATE_CONTROL_ENABLE | JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP,
        ..Default::default()
    };
    cpu.Anonymous.CpuRate = cpu_hard_cap_rate(cores, f64::from(cpus));
    Ok(cpu)
}

/// Convert a per-core CPU quota into a Job Object hard-cap `CpuRate`: 1/100 of a
/// percent of *total* system CPU, in `1..=10000`. `cores` is a fraction of one core
/// (`0.5` = half a core); `cpus` is the host processor count. A quota meeting or
/// exceeding the core count saturates at 100% (`10000`), and the result floors at
/// `1` since the API rejects a zero rate.
#[cfg(feature = "limits")]
fn cpu_hard_cap_rate(cores: f64, cpus: f64) -> u32 {
    let rate = ((cores / cpus) * 10_000.0).round();
    // `f64 as u32` is saturating, but clamp first so the floor-at-1 (zero is invalid)
    // and the 100% ceiling are explicit rather than relying on cast behaviour.
    rate.clamp(1.0, 10_000.0) as u32
}

/// The process-creation `FILETIME` of the process at `pid`, as its raw
/// [`ProcIdentity`] token, or `None` if the process is gone / unqueryable. The
/// creation time is fixed at spawn and never reused within a boot, so it tells a
/// recycled pid apart from the original process (the Windows analogue of Linux's
/// `/proc/<pid>/stat` starttime).
#[cfg(feature = "stats")]
pub(crate) fn process_identity(pid: u32) -> Option<ProcIdentity> {
    let handle = QueryProcessHandle::open(pid).ok()?;
    process_times(handle.as_raw())
        .map(|(creation, _, _)| ProcIdentity::from_raw(filetime_units(creation)))
}

#[cfg(feature = "stats")]
pub(crate) fn process_metrics(pid: u32, expected: Option<ProcIdentity>) -> ProcMetrics {
    let mut metrics = ProcMetrics::default();
    let Ok(handle) = QueryProcessHandle::open(pid) else {
        return metrics;
    };
    let times = process_times(handle.as_raw());

    // Identity gate. `OpenProcess(pid)` resolves the number to *whatever process
    // holds it now* — possibly one that recycled it after our child was reaped —
    // and the handle then pins that process. Comparing the pinned process's
    // creation time (read via the same handle) against the captured identity proves
    // it is our process before we trust ANY reading from this handle, memory
    // included. If the times read failed we can't verify identity, so when one was
    // demanded that counts as a mismatch: return defaults and touch nothing else.
    if let Some(expected) = expected {
        let confirmed = times
            .as_ref()
            .is_some_and(|(creation, _, _)| filetime_units(*creation) == expected.raw());
        if !confirmed {
            return ProcMetrics::default();
        }
    }

    if let Some((_, kernel, user)) = times {
        metrics.cpu_time = Some(Duration::from_nanos(
            filetime_nanos(kernel).saturating_add(filetime_nanos(user)),
        ));
    }

    let mut counters: PROCESS_MEMORY_COUNTERS = unsafe { std::mem::zeroed() };
    counters.cb = std::mem::size_of::<PROCESS_MEMORY_COUNTERS>() as u32;
    // SAFETY: valid handle; `counters` sized via its `cb` field. Reading through the
    // same identity-confirmed handle keeps the memory figure bound to our process,
    // never a recycled stranger's.
    let ok = unsafe { K32GetProcessMemoryInfo(handle.as_raw(), &mut counters, counters.cb) };
    if ok != 0 {
        metrics.peak_memory_bytes = Some(counters.PeakWorkingSetSize as u64);
    }

    metrics
}

impl Drop for Job {
    fn drop(&mut self) {
        if self.skip_drop_kill.is_set() {
            // Clear KILL_ON_JOB_CLOSE so closing the handle does not kill the tree.
            // `SetInformationJobObject` with `JobObjectExtendedLimitInformation`
            // *replaces* the entire extended-limit structure, so a zeroed struct
            // sets `LimitFlags = 0`, dropping `KILL_ON_JOB_CLOSE` and the
            // memory/active-process caps. Intentional — this path only runs under
            // `escalate=false`, so orphaning survivors uncapped is the desired
            // outcome and the caps are no longer meaningful.
            let info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { std::mem::zeroed() };
            // Best-effort: if clearing fails the handle close will still kill —
            // a safe fallback (unexpected kill is better than orphaning ambiguity).
            let _ = set_information_job_object(
                self.handle,
                JobObjectExtendedLimitInformation,
                &info,
                EXTENDED_LIMIT_AXIS,
            );
            // The CPU hard cap lives in a SEPARATE info class, so zeroing the
            // extended-limit struct above does NOT lift it. Clear it too (zeroed
            // `ControlFlags` = disabled) or orphaned survivors stay CPU-throttled
            // forever, inconsistent with the memory/process caps just dropped.
            // Harmless when no CPU cap was set.
            #[cfg(feature = "limits")]
            {
                let cpu: JOBOBJECT_CPU_RATE_CONTROL_INFORMATION = unsafe { std::mem::zeroed() };
                let _ = set_information_job_object(
                    self.handle,
                    JobObjectCpuRateControlInformation,
                    &cpu,
                    CPU_RATE_AXIS,
                );
            }
        }
        // Closing the last handle triggers KILL_ON_JOB_CLOSE → the tree is reaped
        // (unless cleared above). SAFETY: handle came from CreateJobObjectW and is
        // closed exactly once.
        unsafe { CloseHandle(self.handle) };
    }
}

#[cfg(all(test, feature = "process-control"))]
mod thread_tests {
    use super::{process_is_in_job, suspend_or_resume_thread};
    use windows_sys::Win32::Foundation::CloseHandle;
    use windows_sys::Win32::System::JobObjects::CreateJobObjectW;
    use windows_sys::Win32::System::Threading::GetCurrentProcessId;

    #[test]
    fn a_thread_that_exited_after_enumeration_is_harmless() {
        use std::os::windows::io::{AsHandle, AsRawHandle};

        let thread = std::thread::spawn(|| {});
        let handle = thread.as_handle().try_clone_to_owned().unwrap();
        thread.join().unwrap();
        super::suspend_or_resume_handle(handle.as_raw_handle(), true).unwrap();
        super::suspend_or_resume_handle(handle.as_raw_handle(), false).unwrap();
    }

    /// A stale/invalid tid — a thread that exited between the system-wide
    /// snapshot and the `OpenThread` — fails `ERROR_INVALID_PARAMETER` and is
    /// *vacuously* suspended/resumed, not a failure (a single churning thread must
    /// not fail the whole job suspend). `tid = 1` is not a valid thread id (the
    /// kernel allocates thread/process ids as multiples of 4, and 0 is reserved),
    /// so `OpenThread` deterministically fails with `ERROR_INVALID_PARAMETER` and
    /// the fix returns `Ok` — and it can never open or suspend a real thread.
    #[test]
    fn suspend_or_resume_a_stale_tid_is_ok() {
        // `expected_pid`/`job` are irrelevant here: `tid = 1` fails `OpenThread`
        // before the C11 owner check or the C13 membership check ever runs, so a
        // null job handle is never dereferenced.
        let job = std::ptr::null_mut();
        assert!(suspend_or_resume_thread(1, 0, job, true).is_ok());
        assert!(suspend_or_resume_thread(1, 0, job, false).is_ok());
    }

    /// The C13 pid-recycle guard: a process that is NOT a member of *the* job in
    /// question reads as a non-member, so a suspend/resume is skipped. A freshly
    /// created job has no members, so the current process (never assigned to it)
    /// must fail the check — the exact outcome that spares a foreign process whose
    /// pid recycled into a stale member set. Also covers the fail-safe leg: a pid
    /// that cannot be opened yields `false` rather than a spurious "member".
    #[test]
    fn non_member_and_unopenable_pids_are_rejected() {
        // SAFETY: null name/attributes request an unnamed job with defaults;
        // returns null only on failure.
        let job = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
        assert!(!job.is_null(), "failed to create a test job object");

        // The current process is openable but was never assigned to `job`, so
        // `IsProcessInJob` reports it is not a member of THIS job.
        // SAFETY: a plain read of our own pid.
        let me = unsafe { GetCurrentProcessId() };
        assert!(
            !process_is_in_job(me, job),
            "a process not assigned to this job must not read as a member"
        );

        // Fail-safe: `1` is not a valid pid (ids are multiples of 4), so
        // `OpenProcess` fails and the guard returns false — never a stray suspend.
        assert!(
            !process_is_in_job(1, job),
            "an unopenable pid must be treated as a non-member"
        );

        // SAFETY: handle came from CreateJobObjectW; closed exactly once.
        unsafe { CloseHandle(job) };
    }
}

// Error paths of the Job Object limit primitive, driven through the crate's own
// public verbs with one `SetInformationJobObject` call made to fail on demand (see
// `crate::sys::fault_injection`). Every case here is otherwise reachable only on a
// host where the OS genuinely rejects one of the two info-class writes — which is
// why none of them had a regression test before.
#[cfg(all(test, feature = "limits"))]
mod job_limit_error_paths {
    use windows_sys::Win32::Foundation::{ERROR_ACCESS_DENIED, ERROR_INVALID_PARAMETER};

    use super::{CPU_RATE_AXIS, EXTENDED_LIMIT_AXIS};
    use crate::sys::fault_injection::{Faults, Site};
    use crate::{ErrorKind, ErrorReason, LimitKind, LimitReason, ProcessGroup, ResourceLimits};

    const SITE: Site = Site::JobObjectSetInformation;

    /// `update_limits` applies the caps as **two** info-class writes: the extended
    /// limits (flags + memory/process caps) and then the separate CPU-rate class. A
    /// rejection of the *second* — after the first has really been applied by the
    /// kernel — must be reported, not swallowed because "most of it worked": the
    /// group is left in a partially-applied state and the caller has to know.
    #[test]
    fn a_cpu_rate_rejection_after_the_extended_limit_axis_applied_is_reported() {
        let mut group = ProcessGroup::new().expect("an uncapped Job Object group");

        // Let call 1 (extended limits) reach the OS for real; fail call 2
        // (CPU rate) the way a Job Object with a policy-restricted rate control
        // would.
        let faults = Faults::new()
            .fail_from_nth(SITE, None, 2, ERROR_ACCESS_DENIED as i32)
            .arm();

        let err = group
            .update_limits(ResourceLimits {
                max_memory: Some(64 << 20),
                cpu_quota: Some(0.5),
                ..ResourceLimits::default()
            })
            .expect_err("a rejected CPU-rate write must not report the caps as applied");

        assert_eq!(
            faults.matched(SITE),
            2,
            "both axes must be attempted — the first for real, the second faulted"
        );
        assert_eq!(faults.fired(SITE), 1, "exactly the second axis was failed");

        // The public contract for a cap that a capable mechanism could not apply.
        assert_eq!(err.kind(), ErrorKind::ResourceLimit);
        match err.reason() {
            ErrorReason::ResourceLimit {
                kind,
                reason,
                detail,
            } => {
                assert_eq!(*kind, LimitKind::Cpu, "the rejected axis");
                assert_eq!(
                    *reason,
                    LimitReason::Unenforceable,
                    "a Job Object exists and refused the request — not `Unsupported`"
                );
                assert!(
                    detail.contains(CPU_RATE_AXIS),
                    "the detail must name which axis was rejected: {detail}"
                );
                assert!(
                    !detail.contains(EXTENDED_LIMIT_AXIS),
                    "the axis that succeeded must not be blamed: {detail}"
                );
            }
            other => panic!("expected a ResourceLimit failure, got {other:?}"),
        }
    }

    /// Memory and process caps share one extended-limit call. A combined
    /// rejection follows the documented deterministic rule: memory wins when
    /// both axes were requested.
    #[test]
    fn an_extended_limit_rejection_prefers_memory_over_processes() {
        let mut group = ProcessGroup::new().expect("an uncapped Job Object group");
        let faults = Faults::new()
            .fail_every(SITE, Some(EXTENDED_LIMIT_AXIS), ERROR_ACCESS_DENIED as i32)
            .arm();

        let err = group
            .update_limits(ResourceLimits {
                max_memory: Some(64 << 20),
                max_processes: Some(8),
                ..ResourceLimits::default()
            })
            .expect_err("the extended-limit write must be surfaced");

        assert_eq!(faults.fired(SITE), 1);
        assert_eq!(err.limit_kind(), Some(LimitKind::Memory));
        assert_eq!(err.limit_reason(), Some(LimitReason::Unenforceable));
        match err.reason() {
            ErrorReason::ResourceLimit { detail, .. } => {
                assert!(detail.contains(EXTENDED_LIMIT_AXIS));
                assert!(detail.contains("Access is denied") || detail.contains("os error"));
            }
            other => panic!("expected a ResourceLimit failure, got {other:?}"),
        }
    }

    /// When no memory cap is present, a rejected combined extended-limit call
    /// names processes as the honest axis.
    #[test]
    fn an_extended_limit_rejection_uses_processes_without_memory() {
        let mut group = ProcessGroup::new().expect("an uncapped Job Object group");
        let faults = Faults::new()
            .fail_every(SITE, Some(EXTENDED_LIMIT_AXIS), ERROR_ACCESS_DENIED as i32)
            .arm();

        let err = group
            .update_limits(ResourceLimits {
                max_processes: Some(8),
                cpu_quota: Some(0.5),
                ..ResourceLimits::default()
            })
            .expect_err("the extended-limit write must be surfaced");

        assert_eq!(faults.fired(SITE), 1);
        assert_eq!(err.limit_kind(), Some(LimitKind::Processes));
        assert_eq!(err.limit_reason(), Some(LimitReason::Unenforceable));
    }

    /// Clearing a CPU cap that was never enabled is rejected with
    /// `ERROR_INVALID_PARAMETER` ("there is nothing to disable"), and `update_limits`
    /// deliberately treats *that* as success. The allowance must stay narrow: the
    /// same clear rejected for any other reason is a real failure. With no cap
    /// requested it is a plain I/O error, not a limit-capability verdict.
    #[test]
    fn a_cpu_rate_clear_rejected_for_another_reason_still_fails() {
        let mut group = ProcessGroup::new().expect("an uncapped Job Object group");
        let faults = Faults::new()
            .fail_every(SITE, Some(CPU_RATE_AXIS), ERROR_ACCESS_DENIED as i32)
            .arm();

        let err = group
            .update_limits(ResourceLimits::default())
            .expect_err("only ERROR_INVALID_PARAMETER is the benign 'nothing to disable' case");

        assert_eq!(faults.fired(SITE), 1);
        assert_eq!(
            err.kind(),
            ErrorKind::PermissionDenied,
            "no cap was requested, so this is the OS refusal itself — not a \
             ResourceLimit verdict"
        );
        match err.reason() {
            ErrorReason::Io(source) => {
                // `update_limits` re-wraps the OS failure to name the axis, which
                // keeps `kind()` (asserted above) but not the raw errno — so the
                // axis name is what the caller has to go on, and it must be there.
                assert!(
                    source.to_string().contains(CPU_RATE_AXIS),
                    "the refusal must say which axis it was: {source}"
                );
            }
            other => panic!("expected a plain Io failure, got {other:?}"),
        }
    }

    /// The other half of that discrimination, and the one impossible to schedule
    /// without this seam: the *documented* benign rejection really is waved through,
    /// so lifting caps on a group that never carried a CPU cap succeeds.
    #[test]
    fn a_cpu_rate_clear_rejected_as_never_enabled_is_a_success() {
        let mut group = ProcessGroup::new().expect("an uncapped Job Object group");
        let faults = Faults::new()
            .fail_every(SITE, Some(CPU_RATE_AXIS), ERROR_INVALID_PARAMETER as i32)
            .arm();

        group
            .update_limits(ResourceLimits::default())
            .expect("clearing a cap that was never enabled leaves the desired state in force");

        assert_eq!(
            faults.fired(SITE),
            1,
            "the clear really was rejected — the success is the crate's classification of it"
        );
    }
}

// Un-gated (the guard is a core, non-feature-gated type) so a default
// `cargo test -- --ignored` exercises it, not only `--features limits`.
#[cfg(test)]
mod guard_tests {
    /// Whether `pid` is a live process. Self-contained FFI (independent of the
    /// crate's feature-gated helpers) so the test compiles in any config.
    fn pid_alive(pid: u32) -> bool {
        use windows_sys::Win32::Foundation::CloseHandle;
        use windows_sys::Win32::System::Threading::{
            GetExitCodeProcess, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
        };
        const STILL_ACTIVE: u32 = 259;
        // SAFETY: a plain query open; the handle is closed exactly once below.
        let handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
        if handle.is_null() {
            return false; // gone (or no longer openable) — dead for our purposes
        }
        let mut code: u32 = 0;
        // SAFETY: `handle` is a valid process handle from OpenProcess.
        let ok = unsafe { GetExitCodeProcess(handle, &mut code) };
        // SAFETY: closing the handle obtained above, exactly once.
        unsafe { CloseHandle(handle) };
        ok != 0 && code == STILL_ACTIVE
    }

    /// A child created `CREATE_SUSPENDED` and never resumed — the exact state
    /// [`Job::spawn`](super::Job) guards: spawned but not yet assigned to the
    /// job. It runs no user code (a suspended process is still "alive" — its
    /// exit code reads `STILL_ACTIVE`); the guard's reap, or the test cleanup,
    /// terminates it via `TerminateProcess`.
    fn spawn_suspended() -> tokio::process::Child {
        use windows_sys::Win32::System::Threading::CREATE_SUSPENDED;
        tokio::process::Command::new("cmd")
            .args(["/C", "ping -n 30 127.0.0.1 > NUL"])
            .creation_flags(CREATE_SUSPENDED)
            .spawn()
            .expect("spawn the suspended child")
    }

    #[tokio::test]
    #[ignore = "spawns a real subprocess"]
    async fn uncontained_guard_reaps_the_child_on_an_armed_drop() {
        // An armed guard dropped without disarm must terminate the suspended,
        // not-yet-contained child (the spawn→assign unwind path).
        let child = spawn_suspended();
        let pid = child.id().expect("the child has a pid");
        assert!(
            pid_alive(pid),
            "the suspended child is alive right after spawn"
        );
        drop(super::UncontainedChildGuard::arm(child)); // armed → reaps on drop
        let mut dead = false;
        for _ in 0..200 {
            if !pid_alive(pid) {
                dead = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(dead, "an armed guard drop must terminate the child");
    }

    #[tokio::test]
    #[ignore = "spawns a real subprocess"]
    async fn uncontained_guard_disarm_hands_back_a_live_child() {
        // The success path: disarm returns the same child, still running, for the
        // job to own — the guard must not kill a contained child.
        let child = spawn_suspended();
        let pid = child.id().expect("the child has a pid");
        let mut kept = super::UncontainedChildGuard::arm(child).disarm();
        assert!(pid_alive(pid), "disarm must leave the child running");
        // Clean up the suspended child.
        let _ = kept.start_kill();
        let _ = kept.wait().await;
    }
}

#[cfg(test)]
mod thread_resume_tests {
    use std::time::Duration;

    use windows_sys::Win32::Foundation::HANDLE;
    use windows_sys::Win32::System::Threading::CREATE_SUSPENDED;

    #[test]
    fn affinity_must_match_the_requested_mask() {
        super::verify_affinity(3, 3).unwrap();
        for effective in [0, 1, 7] {
            let error = super::verify_affinity(3, effective).unwrap_err();
            assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
        }
    }

    /// The exit code the fixture child reports once it is actually resumed. A
    /// still-suspended child never exits at all, so observing this code is proof
    /// the resume reached the primary thread.
    const RESUMED_EXIT_CODE: i32 = 7;

    fn spawn_suspended_fixture() -> tokio::process::Child {
        tokio::process::Command::new("cmd")
            .args(["/C", "exit 7"])
            .creation_flags(CREATE_SUSPENDED)
            .spawn()
            .expect("spawn the suspended fixture child")
    }

    /// Wait for the resumed child, failing loudly rather than hanging if the
    /// resume silently did nothing.
    async fn expect_resumed(child: &mut tokio::process::Child) {
        let status = tokio::time::timeout(Duration::from_secs(30), child.wait())
            .await
            .expect("a resumed child must exit; a hang means it is still suspended")
            .expect("wait for the resumed child");
        assert_eq!(status.code(), Some(RESUMED_EXIT_CODE));
    }

    #[test]
    fn resume_thread_handle_rejects_an_invalid_handle() {
        let error = super::resume_thread_handle(std::ptr::null_mut())
            .expect_err("ResumeThread failure must never look like a launched child");
        assert_eq!(
            error.raw_os_error(),
            Some(windows_sys::Win32::Foundation::ERROR_INVALID_HANDLE as i32)
        );
    }

    #[test]
    fn the_direct_thread_walk_reports_failure_for_an_unusable_process_handle() {
        // The whole point of the bool return: an entry point that cannot
        // enumerate must hand the caller back to the snapshot walk instead of
        // claiming the child was released.
        assert!(
            !super::resume_process_threads_direct(std::ptr::null_mut()),
            "a refused enumeration must not be reported as a resumed child"
        );
    }

    #[tokio::test]
    #[ignore = "spawns a real subprocess"]
    async fn the_direct_thread_walk_releases_a_suspended_child() {
        let mut child = spawn_suspended_fixture();
        let handle = child.raw_handle().expect("the child has a handle") as HANDLE;
        assert!(
            super::resume_process_threads_direct(handle),
            "ntdll!NtGetNextThread must release the primary thread of a freshly \
             suspended child; if this host lacks the export the spawn path still \
             works through the snapshot fallback, but the fast path is gone"
        );
        expect_resumed(&mut child).await;
    }

    #[tokio::test]
    #[ignore = "spawns a real subprocess"]
    async fn the_snapshot_fallback_still_releases_a_suspended_child() {
        // The documented fallback must stay correct on its own: it is what runs
        // on any host where the ntdll entry point is unavailable.
        let mut child = spawn_suspended_fixture();
        let pid = child.id().expect("the child has a pid");
        super::resume_process_threads_via_snapshot(pid).expect("the snapshot walk resumes");
        expect_resumed(&mut child).await;
    }

    #[tokio::test]
    #[ignore = "spawns a real subprocess"]
    async fn the_combined_resume_releases_a_suspended_child() {
        // The seam `Job::spawn` actually calls, whichever path it takes inside.
        let mut child = spawn_suspended_fixture();
        let pid = child.id().expect("the child has a pid");
        let handle = child.raw_handle().expect("the child has a handle") as HANDLE;
        super::resume_process_threads(pid, handle).expect("the contained child is resumed");
        expect_resumed(&mut child).await;
    }
}

// ToolHelp walks normally terminate with ERROR_NO_MORE_FILES, so failure paths
// are driven through the cursor seams rather than depending on a damaged host.
// The public metadata tests additionally inject the cursor error at the API
// boundary, proving that a failed snapshot is not mistaken for a vanished pid.
#[cfg(all(test, feature = "process-control"))]
mod toolhelp_iteration_error_tests {
    use std::cell::Cell;
    use std::collections::HashMap;
    use std::rc::Rc;

    use windows_sys::Win32::Foundation::{ERROR_ACCESS_DENIED, ERROR_INVALID_HANDLE};
    use windows_sys::Win32::System::Threading::GetCurrentProcessId;

    use super::{
        ProcessSnapshotCursor, ProcessSnapshotEntry, ThreadSnapshotCursor, ThreadSnapshotEntry,
        classify_process_snapshot_false, classify_thread_snapshot_false, collect_process_metadata,
        inject_process_snapshot_error, resume_process_threads_via_cursor,
    };
    use crate::{ErrorReason, ProcessGroup};

    const CHILD_PID: u32 = 41;
    const CHILD_TID: u32 = 43;

    enum ThreadStep {
        Entry(ThreadSnapshotEntry),
        End,
        Error(i32),
    }

    struct ThreadCursor {
        steps: std::vec::IntoIter<ThreadStep>,
        closes: Rc<Cell<usize>>,
    }

    impl ThreadCursor {
        fn new(steps: Vec<ThreadStep>, closes: Rc<Cell<usize>>) -> Self {
            Self {
                steps: steps.into_iter(),
                closes,
            }
        }
    }

    impl ThreadSnapshotCursor for ThreadCursor {
        fn next_entry(&mut self) -> std::io::Result<Option<ThreadSnapshotEntry>> {
            match self.steps.next().unwrap_or(ThreadStep::End) {
                ThreadStep::Entry(entry) => Ok(Some(entry)),
                ThreadStep::End => Ok(None),
                ThreadStep::Error(code) => Err(std::io::Error::from_raw_os_error(code)),
            }
        }
    }

    impl Drop for ThreadCursor {
        fn drop(&mut self) {
            self.closes.set(self.closes.get() + 1);
        }
    }

    enum ProcessStep {
        Entry(ProcessSnapshotEntry),
        End,
        Error(i32),
    }

    struct ProcessCursor {
        steps: std::vec::IntoIter<ProcessStep>,
        closes: Rc<Cell<usize>>,
    }

    impl ProcessCursor {
        fn new(steps: Vec<ProcessStep>, closes: Rc<Cell<usize>>) -> Self {
            Self {
                steps: steps.into_iter(),
                closes,
            }
        }
    }

    impl ProcessSnapshotCursor for ProcessCursor {
        fn next_entry(&mut self) -> std::io::Result<Option<ProcessSnapshotEntry>> {
            match self.steps.next().unwrap_or(ProcessStep::End) {
                ProcessStep::Entry(entry) => Ok(Some(entry)),
                ProcessStep::End => Ok(None),
                ProcessStep::Error(code) => Err(std::io::Error::from_raw_os_error(code)),
            }
        }
    }

    impl Drop for ProcessCursor {
        fn drop(&mut self) {
            self.closes.set(self.closes.get() + 1);
        }
    }

    fn thread_entry() -> ThreadSnapshotEntry {
        ThreadSnapshotEntry {
            thread_id: CHILD_TID,
            owner_process_id: CHILD_PID,
        }
    }

    fn process_entry() -> ProcessSnapshotEntry {
        ProcessSnapshotEntry {
            process_id: CHILD_PID,
            parent_process_id: 7,
            executable: "child.exe".to_owned(),
        }
    }

    #[test]
    fn process_snapshot_first_failure_is_returned_and_closes_once() {
        let closes = Rc::new(Cell::new(0));
        let cursor = ProcessCursor::new(
            vec![ProcessStep::Error(ERROR_ACCESS_DENIED as i32)],
            Rc::clone(&closes),
        );

        let error = collect_process_metadata(cursor)
            .expect_err("Process32FirstW failure must not yield a partial map");

        assert_eq!(error.raw_os_error(), Some(ERROR_ACCESS_DENIED as i32));
        assert_eq!(closes.get(), 1, "the owned snapshot is closed exactly once");
    }

    #[test]
    fn process_snapshot_next_failure_after_an_entry_is_returned_and_closes_once() {
        let closes = Rc::new(Cell::new(0));
        let cursor = ProcessCursor::new(
            vec![
                ProcessStep::Entry(process_entry()),
                ProcessStep::Error(ERROR_ACCESS_DENIED as i32),
            ],
            Rc::clone(&closes),
        );

        let error = collect_process_metadata(cursor)
            .expect_err("Process32NextW failure must not look like normal exhaustion");

        assert_eq!(error.raw_os_error(), Some(ERROR_ACCESS_DENIED as i32));
        assert_eq!(closes.get(), 1, "the owned snapshot is closed exactly once");
    }

    #[test]
    fn process_snapshot_normal_exhaustion_returns_the_complete_map() {
        let closes = Rc::new(Cell::new(0));
        let cursor = ProcessCursor::new(
            vec![ProcessStep::Entry(process_entry()), ProcessStep::End],
            Rc::clone(&closes),
        );

        let map = collect_process_metadata(cursor).expect("normal ToolHelp exhaustion");

        assert_eq!(
            map,
            HashMap::from([(CHILD_PID, (7, String::from("child.exe")))])
        );
        assert_eq!(closes.get(), 1, "the owned snapshot is closed exactly once");
    }

    #[test]
    fn resume_snapshot_first_failure_is_returned_and_closes_once() {
        let closes = Rc::new(Cell::new(0));
        let cursor = ThreadCursor::new(
            vec![ThreadStep::Error(ERROR_ACCESS_DENIED as i32)],
            Rc::clone(&closes),
        );

        let error = resume_process_threads_via_cursor(CHILD_PID, cursor, |_| {
            panic!("a failed Thread32First must not yield an entry")
        })
        .expect_err("Thread32First failure must reach the resume caller");

        assert_eq!(error.raw_os_error(), Some(ERROR_ACCESS_DENIED as i32));
        assert_eq!(closes.get(), 1, "the owned snapshot is closed exactly once");
    }

    #[test]
    fn resume_snapshot_next_failure_after_an_entry_is_returned_and_closes_once() {
        let closes = Rc::new(Cell::new(0));
        let seen = Cell::new(0);
        let cursor = ThreadCursor::new(
            vec![
                ThreadStep::Entry(thread_entry()),
                ThreadStep::Error(ERROR_ACCESS_DENIED as i32),
            ],
            Rc::clone(&closes),
        );

        let error = resume_process_threads_via_cursor(CHILD_PID, cursor, |_| {
            seen.set(seen.get() + 1);
            Ok(())
        })
        .expect_err("Thread32Next failure must not look like normal exhaustion");

        assert_eq!(seen.get(), 1, "the entry before the failure was attempted");
        assert_eq!(error.raw_os_error(), Some(ERROR_ACCESS_DENIED as i32));
        assert_eq!(closes.get(), 1, "the owned snapshot is closed exactly once");
    }

    #[test]
    fn resume_snapshot_normal_exhaustion_resumes_the_matching_entry() {
        let closes = Rc::new(Cell::new(0));
        let seen = Cell::new(0);
        let cursor = ThreadCursor::new(
            vec![ThreadStep::Entry(thread_entry()), ThreadStep::End],
            Rc::clone(&closes),
        );

        resume_process_threads_via_cursor(CHILD_PID, cursor, |tid| {
            assert_eq!(tid, CHILD_TID);
            seen.set(seen.get() + 1);
            Ok(())
        })
        .expect("ERROR_NO_MORE_FILES is normal snapshot exhaustion");

        assert_eq!(seen.get(), 1);
        assert_eq!(closes.get(), 1, "the owned snapshot is closed exactly once");
    }

    #[test]
    fn resume_snapshot_iteration_failure_has_priority_over_thread_failure() {
        let closes = Rc::new(Cell::new(0));
        let cursor = ThreadCursor::new(
            vec![
                ThreadStep::Entry(thread_entry()),
                ThreadStep::Error(ERROR_ACCESS_DENIED as i32),
            ],
            Rc::clone(&closes),
        );

        let error = resume_process_threads_via_cursor(CHILD_PID, cursor, |_| {
            Err(std::io::Error::from_raw_os_error(
                ERROR_INVALID_HANDLE as i32,
            ))
        })
        .expect_err("an incomplete walk must report its iterator failure");

        assert_eq!(
            error.raw_os_error(),
            Some(ERROR_ACCESS_DENIED as i32),
            "the iterator error wins because later entries were never attempted"
        );
        assert_eq!(closes.get(), 1, "the owned snapshot is closed exactly once");
    }

    #[test]
    fn both_snapshot_false_classifiers_only_accept_normal_exhaustion() {
        assert!(
            classify_thread_snapshot_false(windows_sys::Win32::Foundation::ERROR_NO_MORE_FILES)
                .expect("NO_MORE_FILES is normal exhaustion")
                .is_none()
        );
        assert!(
            classify_process_snapshot_false(windows_sys::Win32::Foundation::ERROR_NO_MORE_FILES)
                .expect("NO_MORE_FILES is normal exhaustion")
                .is_none()
        );
        assert_eq!(
            classify_process_snapshot_false(ERROR_ACCESS_DENIED)
                .expect_err("other FALSE results are iterator failures")
                .raw_os_error(),
            Some(ERROR_ACCESS_DENIED as i32)
        );
    }

    fn assert_public_io_error(error: crate::Error, expected: i32) {
        match error.reason() {
            ErrorReason::Io(source) => assert_eq!(source.raw_os_error(), Some(expected)),
            other => panic!("expected an I/O error, got {other:?}"),
        }
    }

    #[test]
    fn members_info_propagates_a_process_snapshot_failure() {
        let _injected = inject_process_snapshot_error(ERROR_ACCESS_DENIED as i32);
        let group = ProcessGroup::new().expect("create an empty test Job Object");

        let error = group
            .members_info()
            .expect_err("members_info must preserve a process snapshot failure");
        assert_public_io_error(error, ERROR_ACCESS_DENIED as i32);
    }

    #[test]
    fn process_info_propagates_a_process_snapshot_failure() {
        let _injected = inject_process_snapshot_error(ERROR_ACCESS_DENIED as i32);
        let pid = unsafe { GetCurrentProcessId() };

        let error = crate::Error::io(
            crate::sys::process_info(pid)
                .expect_err("process_info must preserve a process snapshot failure"),
        );
        assert_public_io_error(error, ERROR_ACCESS_DENIED as i32);
    }
}

// The group-wide ToolHelp walk is otherwise difficult to fail deterministically:
// a healthy desktop normally ends every snapshot with ERROR_NO_MORE_FILES. These
// tests drive the cursor boundary directly, and the public-verbs test injects a
// failure at `Job::for_each_member_thread` so the real public error mapping is
// covered without a subprocess or a damaged host.
#[cfg(all(test, feature = "process-control"))]
mod thread_walk_error_tests {
    use std::cell::Cell;
    use std::collections::HashSet;
    use std::rc::Rc;

    use windows_sys::Win32::Foundation::{
        ERROR_ACCESS_DENIED, ERROR_INVALID_HANDLE, ERROR_NO_MORE_FILES,
    };

    use super::{
        ThreadSnapshotCursor, ThreadSnapshotEntry, classify_thread_snapshot_false,
        inject_thread_walk_error, walk_member_threads,
    };
    use crate::{ErrorReason, ProcessGroup};

    const MEMBER_PID: u32 = 41;
    const MEMBER_TID: u32 = 43;

    enum Step {
        Entry(ThreadSnapshotEntry),
        End,
        Error(i32),
    }

    struct Cursor {
        steps: std::vec::IntoIter<Step>,
        closes: Rc<Cell<usize>>,
    }

    impl Cursor {
        fn new(steps: Vec<Step>, closes: Rc<Cell<usize>>) -> Self {
            Self {
                steps: steps.into_iter(),
                closes,
            }
        }
    }

    impl ThreadSnapshotCursor for Cursor {
        fn next_entry(&mut self) -> std::io::Result<Option<ThreadSnapshotEntry>> {
            match self.steps.next().unwrap_or(Step::End) {
                Step::Entry(entry) => Ok(Some(entry)),
                Step::End => Ok(None),
                Step::Error(code) => Err(std::io::Error::from_raw_os_error(code)),
            }
        }
    }

    impl Drop for Cursor {
        fn drop(&mut self) {
            self.closes.set(self.closes.get() + 1);
        }
    }

    fn member_entry() -> ThreadSnapshotEntry {
        ThreadSnapshotEntry {
            thread_id: MEMBER_TID,
            owner_process_id: MEMBER_PID,
        }
    }

    fn members() -> HashSet<u32> {
        HashSet::from([MEMBER_PID])
    }

    #[test]
    fn a_first_failure_is_returned_and_closes_the_snapshot_once() {
        let closes = Rc::new(Cell::new(0));
        let cursor = Cursor::new(
            vec![Step::Error(ERROR_ACCESS_DENIED as i32)],
            Rc::clone(&closes),
        );

        let error = walk_member_threads(cursor, &members(), |_| -> std::io::Result<()> {
            panic!("a failed first step must not yield an entry")
        })
        .expect_err("Thread32First failure must reach suspend/resume");

        assert_eq!(error.raw_os_error(), Some(ERROR_ACCESS_DENIED as i32));
        assert_eq!(closes.get(), 1, "the owned snapshot is closed exactly once");
    }

    #[test]
    fn a_next_failure_after_an_entry_is_returned_and_closes_once() {
        let closes = Rc::new(Cell::new(0));
        let seen = Cell::new(0);
        let cursor = Cursor::new(
            vec![
                Step::Entry(member_entry()),
                Step::Error(ERROR_ACCESS_DENIED as i32),
            ],
            Rc::clone(&closes),
        );

        let error = walk_member_threads(cursor, &members(), |_| {
            seen.set(seen.get() + 1);
            Ok(())
        })
        .expect_err("Thread32Next failure must not look like normal exhaustion");

        assert_eq!(seen.get(), 1, "one entry was handled before next failed");
        assert_eq!(error.raw_os_error(), Some(ERROR_ACCESS_DENIED as i32));
        assert_eq!(closes.get(), 1, "the owned snapshot is closed exactly once");
    }

    #[test]
    fn normal_exhaustion_after_an_entry_is_successful() {
        let closes = Rc::new(Cell::new(0));
        let seen = Cell::new(0);
        let cursor = Cursor::new(
            vec![Step::Entry(member_entry()), Step::End],
            Rc::clone(&closes),
        );

        walk_member_threads(cursor, &members(), |_| {
            seen.set(seen.get() + 1);
            Ok(())
        })
        .expect("ERROR_NO_MORE_FILES is normal snapshot exhaustion");

        assert_eq!(seen.get(), 1);
        assert_eq!(closes.get(), 1, "the owned snapshot is closed exactly once");
    }

    #[test]
    fn iterator_failure_has_priority_over_an_earlier_thread_failure() {
        let closes = Rc::new(Cell::new(0));
        let cursor = Cursor::new(
            vec![
                Step::Entry(member_entry()),
                Step::Error(ERROR_ACCESS_DENIED as i32),
            ],
            Rc::clone(&closes),
        );

        let error = walk_member_threads(cursor, &members(), |_| {
            Err(std::io::Error::from_raw_os_error(
                ERROR_INVALID_HANDLE as i32,
            ))
        })
        .expect_err("an incomplete walk must report its iterator failure");

        assert_eq!(
            error.raw_os_error(),
            Some(ERROR_ACCESS_DENIED as i32),
            "the iterator error wins because later member threads were never attempted"
        );
        assert_eq!(closes.get(), 1, "the owned snapshot is closed exactly once");
    }

    fn assert_public_io_error(error: crate::Error, expected: i32, operation: &str) {
        match error.reason() {
            ErrorReason::Io(source) => assert_eq!(
                source.raw_os_error(),
                Some(expected),
                "ProcessGroup::{operation} must preserve the ToolHelp error"
            ),
            other => panic!("ProcessGroup::{operation} returned {other:?}, expected Io"),
        }
    }

    #[test]
    fn public_suspend_and_resume_propagate_a_snapshot_failure() {
        for (operation, invoke) in [
            (
                "suspend",
                ProcessGroup::suspend as fn(&ProcessGroup) -> crate::Result<()>,
            ),
            (
                "resume",
                ProcessGroup::resume as fn(&ProcessGroup) -> crate::Result<()>,
            ),
        ] {
            let _injected = inject_thread_walk_error(ERROR_ACCESS_DENIED as i32);
            let group = ProcessGroup::new().expect("create an empty test Job Object");

            let error = invoke(&group).expect_err("the public verb must propagate the failure");
            assert_public_io_error(error, ERROR_ACCESS_DENIED as i32, operation);
        }
    }

    #[test]
    fn the_normal_end_code_is_the_documented_toolhelp_terminator() {
        assert!(
            classify_thread_snapshot_false(ERROR_NO_MORE_FILES)
                .expect("NO_MORE_FILES is normal exhaustion")
                .is_none()
        );
        let error = classify_thread_snapshot_false(ERROR_ACCESS_DENIED)
            .expect_err("every other FALSE result is a real iterator failure");
        assert_eq!(error.raw_os_error(), Some(ERROR_ACCESS_DENIED as i32));
    }
}

#[cfg(all(test, feature = "limits"))]
mod tests {
    use super::cpu_hard_cap_rate;

    #[test]
    fn limit_messages_track_memory_and_process_events_separately() {
        use super::LimitKind;
        let limits = super::ResourceLimits {
            max_processes: Some(10),
            ..Default::default()
        };
        let mut job = super::Job::new(&limits).unwrap();
        assert!(job.limit_messages.is_none());
        job.collect_limit_messages().unwrap();
        let state = job.limit_messages.as_ref().unwrap();
        assert!(!job.received_limit_message(LimitKind::Memory));
        let post = |message, kind| {
            state.post(0, message).unwrap();
            let deadline =
                std::time::Instant::now() + crate::ProcessGroupOptions::default().shutdown_timeout;
            while !job.received_limit_message(kind) {
                assert!(
                    std::time::Instant::now() < deadline,
                    "missing {kind:?} message"
                );
                std::thread::yield_now();
            }
        };
        post(super::JOB_OBJECT_MSG_JOB_MEMORY_LIMIT, LimitKind::Memory);
        assert!(!job.received_limit_message(LimitKind::Processes));
        post(
            super::JOB_OBJECT_MSG_ACTIVE_PROCESS_LIMIT,
            LimitKind::Processes,
        );
        assert!(job.received_limit_message(LimitKind::Memory));
        assert!(!job.received_limit_message(LimitKind::Cpu));
        // The message could come from a nested job with a lower cap.
        let mut capped = super::CappedAxes::default();
        capped.record(&limits);
        assert_eq!(
            job.limit_evidence(capped).processes(),
            super::LimitVerdict::Unknown
        );
    }

    #[test]
    fn processor_masks_survive_limit_updates() {
        // SAFETY: the query returns the active group count directly.
        let groups =
            unsafe { windows_sys::Win32::System::Threading::GetActiveProcessorGroupCount() };
        assert!(groups > 0);
        let requested: Vec<_> = (0..groups).map(|group| (group, 1)).collect();
        let limits = super::ResourceLimits::default();
        let mut job = super::Job::new(&limits).unwrap();
        job.place_on_processors(&requested).unwrap();
        let check_masks = || {
            let mut actual = vec![super::GROUP_AFFINITY::default(); groups.into()];
            let capacity = std::mem::size_of_val(actual.as_slice()) as u32;
            let mut bytes = 0;
            // SAFETY: the live job writes at most one record per active group.
            let ok = unsafe {
                super::QueryInformationJobObject(
                    job.handle,
                    super::JobObjectGroupInformationEx,
                    actual.as_mut_ptr().cast(),
                    capacity,
                    &mut bytes,
                )
            };
            assert_ne!(ok, 0, "{}", std::io::Error::last_os_error());
            assert_eq!(bytes, capacity);
            let mut pairs: Vec<_> = actual.iter().map(|a| (a.Group, a.Mask)).collect();
            pairs.sort_unstable();
            assert_eq!(pairs, requested);
        };
        check_masks();
        job.update_limits(&limits).unwrap();
        check_masks();
    }

    // Read back the rate from an empty job so scheduler load cannot affect the test.
    #[test]
    fn cpu_quota_counts_all_processor_groups_on_create_and_update() {
        use windows_sys::Win32::System::Threading::{
            GetActiveProcessorCount, GetActiveProcessorGroupCount,
        };

        // SAFETY: the group indices come from the system's active group count.
        let processors: u32 = unsafe {
            (0..GetActiveProcessorGroupCount())
                .map(|group| GetActiveProcessorCount(group))
                .sum()
        };
        assert!(processors > 0);

        let mut limits = super::ResourceLimits {
            cpu_quota: Some(1.0),
            ..Default::default()
        };
        let job = super::Job::new(&limits).expect("create a CPU-capped job");
        let rate = || {
            let mut info = super::JOBOBJECT_CPU_RATE_CONTROL_INFORMATION::default();
            // SAFETY: the job is live and the output buffer matches the information class.
            let ok = unsafe {
                super::QueryInformationJobObject(
                    job.handle,
                    super::JobObjectCpuRateControlInformation,
                    std::ptr::from_mut(&mut info).cast(),
                    std::mem::size_of_val(&info) as u32,
                    std::ptr::null_mut(),
                )
            };
            assert_ne!(ok, 0, "{}", std::io::Error::last_os_error());
            assert_eq!(
                info.ControlFlags,
                super::JOB_OBJECT_CPU_RATE_CONTROL_ENABLE
                    | super::JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP
            );
            // SAFETY: hard-cap mode selects the CpuRate member of the union.
            unsafe { info.Anonymous.CpuRate }
        };
        let initial = rate();
        limits.cpu_quota = Some(0.5);
        job.update_limits(&limits).expect("update the CPU quota");
        let cpus = f64::from(processors);
        assert_eq!(
            (initial, rate()),
            (cpu_hard_cap_rate(1.0, cpus), cpu_hard_cap_rate(0.5, cpus))
        );
    }

    #[test]
    fn cpu_rate_maps_per_core_fraction_to_total_system_percent() {
        // Half a core out of eight = 6.25% of the whole machine.
        assert_eq!(cpu_hard_cap_rate(0.5, 8.0), 625);
        // A whole single core on a 1-CPU host = 100%.
        assert_eq!(cpu_hard_cap_rate(1.0, 1.0), 10_000);
        // Asking for every core = 100%.
        assert_eq!(cpu_hard_cap_rate(4.0, 4.0), 10_000);
        // Over-subscribing (more cores than exist) saturates at 100%, never above.
        assert_eq!(cpu_hard_cap_rate(8.0, 4.0), 10_000);
        // A vanishingly small quota floors at 1 — the API rejects a zero rate.
        assert_eq!(cpu_hard_cap_rate(0.0001, 64.0), 1);
    }
}

// Un-gated (`graceful_shutdown` and the latch are core, not feature-gated) so the
// default `cargo test` exercises the Windows re-arm race — no subprocess needed.
#[cfg(test)]
mod rearm_race_tests {
    use std::time::Duration;

    /// Build a bare `Job`, papering over the `limits`-feature gate on `Job::new`.
    fn new_job() -> super::Job {
        #[cfg(feature = "limits")]
        {
            super::Job::new(&crate::limits::ResourceLimits::default()).expect("create a test job")
        }
        #[cfg(not(feature = "limits"))]
        {
            super::Job::new().expect("create a test job")
        }
    }

    /// The documented reuse semantics, through the real `graceful_shutdown`
    /// (`escalate = false`) path: with nothing racing it, the shutdown spares
    /// survivors (Drop clears `KILL_ON_JOB_CLOSE`), and a subsequent spawn/adopt
    /// (which calls `clear()`) re-arms the kill-on-close backstop for the newcomer.
    #[tokio::test]
    async fn non_escalating_shutdown_spares_then_a_rearm_re_arms() {
        let job = new_job();
        job.graceful_shutdown(0, Duration::ZERO, false)
            .await
            .expect("graceful shutdown");
        assert!(
            job.skip_drop_kill.is_set(),
            "escalate=false spares survivors: Drop clears KILL_ON_JOB_CLOSE"
        );
        job.skip_drop_kill.clear();
        assert!(
            !job.skip_drop_kill.is_set(),
            "a member that joined after the spare re-arms Drop's kill-on-close"
        );
    }

    /// The atomic path bypasses the shared graceful driver but must retain its
    /// tokio-clock reporting contract. Advancing a paused clock between calls does
    /// not add wall-clock time to either synchronous operation.
    #[tokio::test(start_paused = true)]
    async fn atomic_shutdown_elapsed_uses_tokio_clock() {
        let job = new_job();

        let before_advance = job
            .graceful_shutdown(0, Duration::ZERO, true)
            .await
            .expect("atomic shutdown before clock advance");
        tokio::time::advance(Duration::from_secs(60)).await;
        let after_advance = job
            .graceful_shutdown(0, Duration::ZERO, true)
            .await
            .expect("atomic shutdown after clock advance");

        assert_eq!(before_advance.elapsed, Duration::ZERO);
        assert_eq!(after_advance.elapsed, Duration::ZERO);
    }

    /// T-079 (Windows job re-arm race): a spawn/adopt that re-arms the backstop
    /// between a non-escalating shutdown's epoch snapshot and its final `request`
    /// must win — the stale request must not re-spare the fresh child. The Windows
    /// `graceful_shutdown(escalate = false)` body is exactly `begin_shutdown()` …
    /// `request(epoch)` with the concurrent spawn/adopt's `clear()` interleaving
    /// between; this reproduces that ordering deterministically on the real `Job`'s
    /// latch, no subprocess required.
    #[tokio::test]
    async fn a_concurrent_rearm_wins_over_a_stale_non_escalating_request() {
        let job = new_job();
        job.skip_drop_kill.clear(); // a live reused job — backstop already armed
        // The shutdown snapshots its generation…
        let epoch = job.skip_drop_kill.begin_shutdown();
        // …a concurrent spawn/adopt re-arms the backstop for a fresh child…
        job.skip_drop_kill.clear();
        // …and only now does the shutdown's stale request land.
        job.skip_drop_kill.request(epoch);
        assert!(
            !job.skip_drop_kill.is_set(),
            "a child assigned to the job mid-shutdown must keep its kill-on-close \
             backstop — the stale request must not re-spare it"
        );
    }

    /// The Job Object accounting readout, against a real (empty) job — no
    /// subprocess, so this is deterministic: a job nothing has ever been assigned
    /// to has moved no bytes and used no CPU, and every counter the mechanism keeps
    /// reads as an accounted **zero**, while the one it does *not* keep reads
    /// `None`.
    ///
    /// That split is the point of the test. `io_read_bytes`/`io_write_bytes` come
    /// from the job's own `IO_COUNTERS`, so `Some(0)` here is a measurement;
    /// `peak_process_count` is `None` because no Job Object counter answers it, and
    /// pinning that keeps a later "helpful" substitution — `ActiveProcesses` (now)
    /// or `TotalProcesses` (ever), neither of which is a peak — from silently
    /// becoming a fabricated answer.
    #[cfg(feature = "stats")]
    #[test]
    fn job_stats_report_the_io_counters_and_no_peak_process_count() {
        let job = new_job();
        let stats = job.stats().expect("an empty job reports its accounting");

        assert_eq!(stats.active_process_count, 0);
        assert_eq!(stats.io_read_bytes, Some(0));
        assert_eq!(stats.io_write_bytes, Some(0));
        assert_eq!(
            stats.peak_process_count, None,
            "a Job Object keeps no peak-concurrency counter; None is the honest answer"
        );
        // The counters that were already here are untouched by the switch to the
        // basic+io accounting class — the same fields, from the same block.
        assert_eq!(stats.total_cpu_time, Some(Duration::ZERO));
        assert!(stats.peak_memory_bytes.is_some());
    }
}

// T-139: the opt-in console-CTRL graceful path. Un-gated (the leader tracking,
// routing and drain check are core, not feature-gated) so the default
// `cargo test` exercises most of this module without a subprocess, driven
// against an empty job and our own (non-member) pid as a stand-in leader. The
// T-154 pruning regression test is the one exception — it drives the real
// `Job::spawn` against real short-lived children and is `#[ignore]`d
// accordingly (see K-028-adjacent convention in `guard_tests` above).
#[cfg(test)]
mod ctrl_break_tests {
    use std::time::Duration;

    use windows_sys::Win32::System::Threading::GetCurrentProcessId;

    /// Build a bare `Job`, papering over the `limits`-feature gate on `Job::new`.
    fn new_job() -> super::Job {
        #[cfg(feature = "limits")]
        {
            super::Job::new(&crate::limits::ResourceLimits::default()).expect("create a test job")
        }
        #[cfg(not(feature = "limits"))]
        {
            super::Job::new().expect("create a test job")
        }
    }

    /// The drain check reports a fresh, empty job as drained (no active member),
    /// so the CTRL driver's poll ends immediately rather than riding the grace.
    #[test]
    fn an_empty_job_reports_drained() {
        let job = new_job();
        assert!(
            super::job_is_drained(job.handle),
            "an empty job has zero active processes, so it is drained"
        );
    }

    /// The GUI-graceful probe is membership-scoped: a fresh, empty job owns no
    /// top-level window, so `job_has_windowed_member` is false and
    /// `close_member_windows` posts nothing. This is the load-bearing safety
    /// property — a `WM_CLOSE` is never posted onto an unrelated app's window (or
    /// the test runner's own, which is not a member of this job), only onto a live
    /// member's. It runs on every desktop (the enumeration visits all top-level
    /// windows; none pass the `process_is_in_job` filter for this empty job).
    #[test]
    fn an_empty_job_has_no_windowed_member_and_closes_nothing() {
        let job = new_job();
        assert!(
            !super::job_has_windowed_member(job.handle),
            "an empty job owns no top-level window"
        );
        assert_eq!(
            super::close_member_windows(job.handle),
            0,
            "no member window means no WM_CLOSE is posted — never onto an unrelated \
             app's window or the test runner's own"
        );
    }

    /// The narrowed `signal` contract: `Int`/`Term` on a group with neither a
    /// console-CTRL leader nor a windowed member (a fresh empty job is both) still
    /// reports `Unsupported` — a Job Object can't deliver a POSIX Int/Term when
    /// there is nothing to soft-close.
    #[cfg(feature = "process-control")]
    #[test]
    fn signal_int_or_term_without_a_soft_close_target_is_unsupported() {
        let job = new_job();
        for sig in [crate::Signal::Int, crate::Signal::Term] {
            let err = job
                .signal(sig)
                .expect_err("no console/windowed target to reach");
            assert_eq!(
                err.kind(),
                std::io::ErrorKind::Unsupported,
                "{sig:?} on a group with no console/windowed member is Unsupported"
            );
        }
    }

    /// The WM_CLOSE tier narrowed the contract for `Int`/`Term` ONLY: every other
    /// curated non-`Kill` signal stays unconditionally `Unsupported` on Windows.
    #[cfg(feature = "process-control")]
    #[test]
    fn signal_other_curated_variants_stay_unsupported() {
        let job = new_job();
        for sig in [
            crate::Signal::Hup,
            crate::Signal::Quit,
            crate::Signal::Usr1,
            crate::Signal::Usr2,
            crate::Signal::Other(9),
        ] {
            let err = job.signal(sig).expect_err("not a soft-close signal");
            assert_eq!(
                err.kind(),
                std::io::ErrorKind::Unsupported,
                "{sig:?} remains Unsupported on Windows"
            );
        }
    }

    /// The side-effect-free soft-stop capability probe agrees with the narrowed
    /// `signal` contract on the negative case: a fresh empty job has neither a
    /// console-CTRL leader nor a windowed member, so `soft_stop_scope` reports
    /// `Unsupported` — exactly when `signal(Int/Term)` would too. No spawn, no
    /// signal delivered.
    #[cfg(feature = "process-control")]
    #[test]
    fn soft_stop_scope_on_an_empty_job_is_unsupported() {
        let job = new_job();
        assert_eq!(
            job.soft_stop_scope(),
            crate::SoftStopScope::Unsupported,
            "an empty job can soft-stop nothing"
        );
    }

    /// The probe counts only leaders that are STILL live members of THIS job,
    /// exactly as `ctrl_break_live_leaders` does before delivering — so a recorded
    /// leader that is NOT a member (here our own pid, a non-member, mirroring
    /// `a_recorded_non_member_leader_is_never_signalled`) does not fake a soft-stop
    /// capability. The job being otherwise empty (no windowed member either), the
    /// honest answer stays `Unsupported`. Reads state without pruning the recorded
    /// list or delivering anything — the test process reaching its assertions is
    /// proof no CTRL_BREAK was sent to the (handler-less) runner.
    #[cfg(feature = "process-control")]
    #[test]
    fn soft_stop_scope_ignores_a_non_member_leader() {
        let job = new_job();
        // SAFETY: a plain read of our own pid — a non-member of this job.
        let me = unsafe { GetCurrentProcessId() };
        job.ctrl_break_leaders
            .lock()
            .expect("lock leaders")
            .push(me);

        assert_eq!(
            job.soft_stop_scope(),
            crate::SoftStopScope::Unsupported,
            "a recorded but non-member leader is not a reachable soft-stop target"
        );
        // The probe is side-effect-free: it must not have pruned the recorded
        // (stale) leader out of the list.
        assert_eq!(
            job.ctrl_break_leaders.lock().expect("lock leaders").len(),
            1,
            "soft_stop_scope must not mutate the recorded-leader list"
        );
    }

    /// A ~30s console child, spawned into its own process group so a CTRL_BREAK
    /// reaches its group and not the test runner's console.
    #[cfg(feature = "process-control")]
    fn opt_in_sleeper() -> tokio::process::Command {
        let mut cmd = tokio::process::Command::new("ping");
        cmd.args(["-n", "30", "127.0.0.1"]);
        cmd
    }

    /// Poll `process_is_in_job` up to ~5s for the just-spawned child to read as a
    /// live member (it should be immediate) before treating it as a soft-stop
    /// target — the membership the probe/delivery both key off.
    #[cfg(feature = "process-control")]
    async fn wait_until_member(pid: u32, job: &super::Job) {
        for _ in 0..500 {
            if super::process_is_in_job(pid, job.handle) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("pid {pid} never became a live job member");
    }

    /// Item 1 (the closed test gap): `Job::signal(Term)` / `Job::signal(Int)`
    /// against a job holding a REAL, live opt-in console leader returns `Ok(())` —
    /// the direct positive `signal` assertion the existing tests never made (they
    /// drive `graceful_shutdown` with a non-member stand-in leader, or the empty-job
    /// `Unsupported` case only). The child is spawned with
    /// `windows_new_process_group`, so the CTRL_BREAK lands on its own group, not
    /// the runner's console; `ping` ignores it (K-028) and rides on, so the job
    /// stays reapable at the end.
    #[cfg(feature = "process-control")]
    #[tokio::test]
    #[ignore = "spawns a real opt-in console child and soft-signals it"]
    async fn signal_term_and_int_reach_a_live_opt_in_leader() {
        let job = new_job();
        let opts = crate::sys::SpawnOptions {
            windows_new_process_group: true,
            ..Default::default()
        };
        let mut child = job
            .spawn(&mut opt_in_sleeper(), &opts)
            .expect("spawn opt-in console child");
        let pid = child.id().expect("child has a pid");
        wait_until_member(pid, &job).await;

        // The opt-in leader is a live member, so the soft close reaches it:
        // `signal` returns Ok rather than the empty-job Unsupported.
        job.signal(crate::Signal::Term)
            .expect("Term reaches a live opt-in console leader");
        job.signal(crate::Signal::Int)
            .expect("Int reaches a live opt-in console leader");

        // Tear the tree down deterministically regardless of the child's own
        // CTRL_BREAK handling.
        let _ = job.kill_all();
        let _ = child.wait().await;
    }

    /// The Windows positive for the capability probe: with a real, live opt-in
    /// console leader in the job, `soft_stop_scope` reports `OptInMembers`, and it
    /// is consistent with the real `signal` outcome on that same job (both agree a
    /// soft stop is available). The side-effect-free probe is called BEFORE any
    /// signal.
    #[cfg(feature = "process-control")]
    #[tokio::test]
    #[ignore = "spawns a real opt-in console child and probes soft-stop availability"]
    async fn soft_stop_scope_reports_opt_in_members_for_a_live_leader() {
        let job = new_job();
        let opts = crate::sys::SpawnOptions {
            windows_new_process_group: true,
            ..Default::default()
        };
        let mut child = job
            .spawn(&mut opt_in_sleeper(), &opts)
            .expect("spawn opt-in console child");
        let pid = child.id().expect("child has a pid");
        wait_until_member(pid, &job).await;

        // The probe (side-effect-free, before any delivery) sees the live opt-in
        // leader and reports the soft stop as available.
        assert_eq!(
            job.soft_stop_scope(),
            crate::SoftStopScope::OptInMembers,
            "a live opt-in console leader makes a soft stop available"
        );
        // Consistency with the actual verb: a real soft `signal` succeeds on the
        // same job, matching what the probe reported.
        job.signal(crate::Signal::Term)
            .expect("Term reaches the live opt-in leader the probe reported");

        let _ = job.kill_all();
        let _ = child.wait().await;
    }

    /// A recorded pid that is not a live job member cannot manufacture a graceful
    /// tier. The same recycle-safe membership gate used by `signal` and
    /// `soft_stop_scope` keeps teardown on the prompt atomic branch and reports the
    /// soft signal as unsupported. The test process surviving is also proof no
    /// CTRL_BREAK was sent to our own (handler-less) process.
    #[tokio::test]
    async fn a_recorded_non_member_leader_is_never_signalled() {
        let job = new_job();
        // SAFETY: a plain read of our own pid.
        let me = unsafe { GetCurrentProcessId() };
        job.ctrl_break_leaders
            .lock()
            .expect("lock leaders")
            .push(me);

        let start = std::time::Instant::now();
        let outcome = job
            .graceful_shutdown(crate::sys::SIGTERM_RAW, Duration::from_secs(30), true)
            .await
            .expect("ctrl-break graceful shutdown of an empty job");
        assert_eq!(
            outcome.soft,
            crate::sys::graceful::SoftDelivery::Unsupported,
            "a stale leader does not create a soft-shutdown tier"
        );
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "a stale leader must not introduce a grace wait (took {:?})",
            start.elapsed()
        );
        assert!(
            job.ctrl_break_leaders.lock().expect("lock leaders").len() == 1,
            "the recorded leader is retained across a shutdown"
        );
    }

    /// The atomic path honors `escalate = false` sparing when a stale recorded
    /// leader is the only putative soft target. It latches `skip_drop_kill` so
    /// `Drop` clears `KILL_ON_JOB_CLOSE`, while a subsequent spawn/adopt still
    /// re-arms the backstop.
    #[tokio::test]
    async fn a_stale_ctrl_leader_uses_atomic_non_escalating_shutdown() {
        let job = new_job();
        // SAFETY: a plain read of our own pid — a non-member leader (skipped by
        // the recycle guard), so no CTRL_BREAK reaches the test runner.
        let me = unsafe { GetCurrentProcessId() };
        job.ctrl_break_leaders
            .lock()
            .expect("lock leaders")
            .push(me);

        job.graceful_shutdown(crate::sys::SIGTERM_RAW, Duration::ZERO, false)
            .await
            .expect("non-escalating ctrl-break shutdown");
        assert!(
            job.skip_drop_kill.is_set(),
            "a non-escalating atomic shutdown spares survivors: Drop clears KILL_ON_JOB_CLOSE"
        );
        // A subsequent spawn/adopt re-arms it, as on every backend.
        job.skip_drop_kill.clear();
        assert!(
            !job.skip_drop_kill.is_set(),
            "a reused job re-arms the backstop"
        );
    }

    /// T-154 regression: `ctrl_break_leaders` must stay bounded across a
    /// long-lived shared job's lifetime, not grow by one per opt-in spawn
    /// regardless of exits. Drives the real `Job::spawn` (unlike the other tests
    /// in this module, which push a stand-in pid directly) across three
    /// spawn+exit cycles of real, short-lived children and asserts each new
    /// opt-in spawn prunes the previous cycle's now-dead leader before recording
    /// itself — the list only ever holds the single currently-live leader, never
    /// the whole spawn history.
    ///
    /// Between "exit" and "prune" the test polls `process_is_in_job` — the same
    /// recycle guard `spawn`'s pruning uses — down to `false` rather than
    /// asserting the very next instruction after `wait()`/`drop`: a just-exited
    /// process's pid can stay openable, and its job association readable, for a
    /// short OS-timed window past our own handle closing (some other observer —
    /// AV/ETW/csrss bookkeeping — can transiently hold the last reference), so
    /// asserting immediately would be a race against Windows process teardown
    /// timing, not against this pruning logic.
    #[tokio::test]
    #[ignore = "spawns real subprocesses"]
    async fn stale_leaders_are_pruned_across_spawn_and_exit_cycles() {
        let job = new_job();
        let opts = crate::sys::SpawnOptions {
            windows_new_process_group: true,
            ..Default::default()
        };

        fn short_lived_cmd() -> tokio::process::Command {
            let mut cmd = tokio::process::Command::new("cmd");
            cmd.args(["/C", "exit 0"]);
            cmd
        }

        /// Waits (bounded) for `pid` to stop reading as a member of `job` via
        /// the same `process_is_in_job` guard `spawn`'s pruning consults, so
        /// the test's own assertions race the pruning logic, not the OS's
        /// process-teardown timing.
        async fn wait_until_pruneable(pid: u32, job: &super::Job) {
            for _ in 0..500 {
                if !super::process_is_in_job(pid, job.handle) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("pid {pid} still reads as a job member after 5s — can't test pruning");
        }

        // Cycle 1: spawn, then wait out and drop the child, and wait for its
        // job membership to actually clear before treating it as prune-able.
        let mut child1 = job
            .spawn(&mut short_lived_cmd(), &opts)
            .expect("spawn first opt-in child");
        let pid1 = child1.id().expect("first child has a pid");
        child1.wait().await.expect("first child exits");
        drop(child1);
        assert_eq!(
            job.ctrl_break_leaders.lock().expect("lock leaders").clone(),
            vec![pid1],
            "the first leader is recorded right after its spawn"
        );
        wait_until_pruneable(pid1, &job).await;

        // Cycle 2: a second opt-in spawn into the SAME job must prune the now-
        // dead first leader before recording itself — the list must not simply
        // grow to two entries.
        let mut child2 = job
            .spawn(&mut short_lived_cmd(), &opts)
            .expect("spawn second opt-in child");
        let pid2 = child2.id().expect("second child has a pid");
        assert_eq!(
            job.ctrl_break_leaders.lock().expect("lock leaders").clone(),
            vec![pid2],
            "spawn prunes the stale first leader and records only the live second one"
        );
        child2.wait().await.expect("second child exits");
        drop(child2);
        wait_until_pruneable(pid2, &job).await;

        // Cycle 3: repeating the pattern proves the list stays bounded across
        // more than one spawn+exit cycle, not just the first pruning.
        let mut child3 = job
            .spawn(&mut short_lived_cmd(), &opts)
            .expect("spawn third opt-in child");
        let pid3 = child3.id().expect("third child has a pid");
        assert_eq!(
            job.ctrl_break_leaders.lock().expect("lock leaders").clone(),
            vec![pid3],
            "the list stays bounded to the single live leader across a second \
             spawn+exit cycle"
        );
        let _ = child3.kill().await;
    }
}

// The per-process identity gate (T-090): a metrics read that names a pid whose
// current OS start identity does not match the captured one must yield defaults,
// never the stranger's counters — the fail-safe that stops a recycled pid from
// corrupting a `profile`/`cpu_time`/`peak_memory_bytes` sample. Driven against our
// OWN live process (`GetCurrentProcessId`), which is guaranteed present and has a
// stable creation time, so a wrong identity deterministically stands in for a
// reused pid — no second process or reuse simulation needed.
#[cfg(all(test, feature = "stats"))]
mod metrics_identity_tests {
    use super::{ProcIdentity, process_identity, process_metrics};
    use windows_sys::Win32::System::Threading::GetCurrentProcessId;

    #[test]
    fn identity_is_captured_and_matches_a_same_process_read() {
        // SAFETY: a plain read of our own pid.
        let me = unsafe { GetCurrentProcessId() };
        let id = process_identity(me).expect("our own live process has a creation time");

        // The captured identity matches on a re-read (a live process keeps its
        // creation time), so the gated read returns real counters.
        let gated = process_metrics(me, Some(id));
        assert!(
            gated.cpu_time.is_some(),
            "an identity-matched read of our own process reports CPU time"
        );
        assert!(
            gated.peak_memory_bytes.is_some(),
            "an identity-matched read of our own process reports peak memory"
        );
    }

    #[test]
    fn a_mismatched_identity_yields_defaults_not_the_live_process_counters() {
        // SAFETY: a plain read of our own pid.
        let me = unsafe { GetCurrentProcessId() };
        let real = process_identity(me).expect("our own live process has a creation time");

        // A wrong identity models a pid recycled by a different process: even though
        // the pid is very much alive (it is us), the gate must refuse to fold ANY of
        // this process's counters, returning the all-`None` default.
        let bogus = ProcIdentity::from_raw(real.raw().wrapping_add(1));
        let gated = process_metrics(me, Some(bogus));
        assert!(
            gated.cpu_time.is_none() && gated.peak_memory_bytes.is_none(),
            "a mismatched identity must yield defaults, never the live process's \
             CPU/memory — the recycled-pid fail-safe"
        );

        // Without a demanded identity the number-only behavior is preserved.
        let ungated = process_metrics(me, None);
        assert!(
            ungated.cpu_time.is_some(),
            "an unchecked read (identity None) still reports metrics"
        );
    }
}
