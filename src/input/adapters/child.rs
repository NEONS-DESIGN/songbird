use crate::input::{AudioStream, Input, LiveInput};
use std::{
    io::{Error as IoError, ErrorKind as IoErrorKind, Read, Result as IoResult},
    mem,
    process::Child,
};
use symphonia::core::io::{MediaSource, ReadOnlySource};
use tokio::runtime::Handle;
use tracing::debug;

/// Handle for a child process which ensures that any subprocesses are properly closed
/// on drop.
///
/// # Warning
/// To allow proper cleanup of child processes, if you create a process chain you must
/// make sure to use `From<Vec<Child>>`. Here, the *last* process in the `Vec` will be
/// used as the audio byte source.
#[derive(Debug)]
pub struct ChildContainer(pub Vec<Child>);

impl Read for ChildContainer {
    fn read(&mut self, buffer: &mut [u8]) -> IoResult<usize> {
        match self.0.last_mut() {
            // Local patch: a child spawned without a piped stdout gives an error rather
            // than a panic on the thread reading the audio.
            Some(ref mut child) => match child.stdout.as_mut() {
                Some(stdout) => stdout.read(buffer),
                None => Err(IoError::new(
                    IoErrorKind::NotConnected,
                    "Last child process has no piped stdout.",
                )),
            },
            None => Ok(0),
        }
    }
}

impl ChildContainer {
    /// Create a new [`ChildContainer`] from a child process
    #[must_use]
    pub fn new(children: Vec<Child>) -> Self {
        Self(children)
    }
}

impl From<Child> for ChildContainer {
    fn from(container: Child) -> Self {
        Self(vec![container])
    }
}

impl From<Vec<Child>> for ChildContainer {
    fn from(container: Vec<Child>) -> Self {
        Self(container)
    }
}

impl From<ChildContainer> for Input {
    fn from(val: ChildContainer) -> Self {
        let audio_stream = AudioStream {
            input: Box::new(ReadOnlySource::new(val)) as Box<dyn MediaSource>,
        };
        Input::Live(LiveInput::Raw(audio_stream), None)
    }
}

impl Drop for ChildContainer {
    fn drop(&mut self) {
        let children = mem::take(&mut self.0);

        if let Ok(handle) = Handle::try_current() {
            handle.spawn_blocking(move || {
                cleanup_child_processes(children);
            });
        } else {
            cleanup_child_processes(children);
        }
    }
}

fn cleanup_child_processes(mut children: Vec<Child>) {
    // Local patch: kill every process of the chain before waiting on any of them. Only
    // the last one was killed, so waiting on an earlier process (e.g., one stuck on the
    // network) could block the disposal thread forever. Errors are logged per process
    // so that one failure does not skip the others.
    for child in children.iter_mut().rev() {
        if let Err(e) = child.kill() {
            debug!("Error killing child process: {:?}", e);
        }
    }

    for child in children.iter_mut().rev() {
        if let Err(e) = child.wait() {
            debug!("Error awaiting child process: {:?}", e);
        }
    }
}

// Local patch: tests for the child process cleanup and the missing stdout error.
#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::ErrorKind,
        process::{Command, Stdio},
        time::{Duration, Instant},
    };

    const LONG_RUN_SECS: &str = "30";
    const DROP_LIMIT: Duration = Duration::from_secs(5);

    fn long_running(stdout: Stdio) -> Child {
        #[cfg(windows)]
        let mut cmd = {
            let mut cmd = Command::new("ping");
            cmd.args(["-n", LONG_RUN_SECS, "127.0.0.1"]);
            cmd
        };
        #[cfg(not(windows))]
        let mut cmd = {
            let mut cmd = Command::new("sleep");
            cmd.arg(LONG_RUN_SECS);
            cmd
        };
        cmd.stdin(Stdio::null())
            .stdout(stdout)
            .stderr(Stdio::null())
            .spawn()
            .unwrap()
    }

    #[test]
    #[ntest::timeout(20_000)]
    fn drop_kills_every_child() {
        let container = ChildContainer::new(vec![
            long_running(Stdio::piped()),
            long_running(Stdio::piped()),
        ]);
        let start = Instant::now();
        drop(container);
        assert!(start.elapsed() < DROP_LIMIT);
    }

    #[test]
    #[ntest::timeout(20_000)]
    fn read_without_stdout_is_an_error() {
        let mut container = ChildContainer::from(long_running(Stdio::null()));
        let mut buf = [0u8; 16];
        let err = container.read(&mut buf).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotConnected);
    }
}
