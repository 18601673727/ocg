use std::os::unix::process::CommandExt;
use std::{
    fs,
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
use uuid::Uuid;

pub const TIMEOUT: Duration = Duration::from_secs(20);
pub const BINARY: &str = env!("CARGO_BIN_EXE_ocg");

pub struct Directory(pub PathBuf);

impl Directory {
    pub fn new() -> Self {
        let path = std::env::temp_dir().join(format!("ocg-acceptance-{}", Uuid::now_v7()));
        fs::create_dir(&path).unwrap();
        Self(path.canonicalize().unwrap())
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

pub struct Host {
    child: Option<Child>,
    pub address: String,
    pub token: String,
}

impl Host {
    pub async fn start(root: &Path) -> Self {
        let data = root.join("data");
        fs::create_dir_all(&data).unwrap();
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let address = format!("http://127.0.0.1:{port}");
        let token = format!("acceptance-{}", Uuid::now_v7());
        let log = root.join("host.log");
        let output = fs::File::create(&log).unwrap();
        let child = Command::new(BINARY)
            .process_group(0)
            .env("OCG_DATA_DIR", data)
            .env("OCG_API_PORT", port.to_string())
            .env("OCG_API_TOKEN", &token)
            .env("NO_PROXY", "127.0.0.1,localhost")
            .env("no_proxy", "127.0.0.1,localhost")
            .stdin(Stdio::null())
            .stdout(output.try_clone().unwrap())
            .stderr(output)
            .spawn()
            .unwrap();
        let mut host = Self {
            child: Some(child),
            address,
            token,
        };
        let until = Instant::now() + TIMEOUT;
        loop {
            let log = fs::read_to_string(&log).unwrap();
            let status = host.child.as_mut().unwrap().try_wait().unwrap();
            assert!(
                status.is_none() && Instant::now() < until,
                "host startup ({status:?}): {log}"
            );
            if log.contains(&format!("listening on {}", host.address))
                && log.contains("OCG signal listener ready")
            {
                return host;
            }
            ntex::time::sleep(Duration::from_millis(10)).await;
        }
    }
    pub fn crash(&mut self) {
        let mut child = self.child.take().unwrap();
        child.kill().unwrap();
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(child.wait().unwrap().signal(), Some(libc::SIGKILL));
    }
    pub async fn stop(&mut self) {
        let child = self.child.as_mut().unwrap();
        assert_eq!(unsafe { libc::kill(child.id() as _, libc::SIGTERM) }, 0);
        let until = Instant::now() + TIMEOUT;
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                assert!(status.success(), "{status}");
                self.child.take();
                return;
            }
            assert!(Instant::now() < until, "host did not shut down");
            ntex::time::sleep(Duration::from_millis(10)).await;
        }
    }
}
impl Drop for Host {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

pub fn project(root: &Path, index: usize) -> PathBuf {
    let path = root.join(format!("project-{index}"));
    fs::create_dir(&path).unwrap();
    assert!(
        Command::new("git")
            .args(["init", "-q"])
            .current_dir(&path)
            .status()
            .unwrap()
            .success()
    );
    fs::write(path.join("probe.txt"), format!("project-{index}\n")).unwrap();
    path
}
