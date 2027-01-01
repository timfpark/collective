//! Keep the selected stream across review and vault questions. The caller sends a
//! bounded operation after review, not a key or an unlocked store. EOF or
//! unexpected input during work cancels it, never authorizes a retry.

use super::*;

pub(super) const HEADER: [u8; 4] = [b'A', VERSION, 0, 0];
const CREATED: u8 = b'V';
const DELETED: u8 = b'D';
const PUBLISHER: u8 = b'P';
const REVIEW: Duration = Duration::from_secs(300);
pub(super) const WINDOW: Duration = Duration::from_secs(900);

pub(crate) struct StorageClient(UnixStream);

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum VaultQuestion {
    Created,
    Deleted,
}

pub(crate) enum StorageQuestion {
    Vault(VaultQuestion),
    Publisher(Vec<u8>),
}

impl Attachment {
    pub(crate) async fn storage(mut self) -> io::Result<StorageClient> {
        timeout_at(self.1, async {
            self.0.write_all(&HEADER).await?;
            if self.0.read_u8().await? != READY {
                return Err(ErrorKind::InvalidData.into());
            }
            Ok(StorageClient(self.0))
        })
        .await?
    }
}

impl StorageClient {
    pub(crate) async fn review<T>(&mut self, work: impl Future<Output = T>) -> io::Result<T> {
        timeout(REVIEW, connected(&mut self.0, work)).await?
    }

    pub(crate) async fn decline(mut self) -> io::Result<()> {
        timeout(DEADLINE, async {
            write_frame(&mut self.0, 0, &[]).await?;
            if !matches!(read_reply(&mut self.0).await?, Ok(body) if body.is_empty()) {
                return Err(ErrorKind::InvalidData.into());
            }
            Ok(())
        })
        .await?
    }

    pub(crate) async fn submit(
        mut self,
        body: &[u8],
        mut confirm: impl AsyncFnMut(StorageQuestion) -> io::Result<bool>,
    ) -> io::Result<Reply> {
        timeout(WINDOW, async {
            write_body(&mut self.0, VERSION, 0, body).await?;
            let mut tag = self.0.read_u8().await?;
            // At most one review and two vault changes.
            for _ in 0..3 {
                let question = match tag {
                    CREATED => StorageQuestion::Vault(VaultQuestion::Created),
                    DELETED => StorageQuestion::Vault(VaultQuestion::Deleted),
                    PUBLISHER => {
                        let length = usize::from(self.0.read_u16().await?);
                        if !(1..=MAX_BODY).contains(&length) {
                            return Err(ErrorKind::InvalidData.into());
                        }
                        let mut body = vec![0; length];
                        self.0.read_exact(&mut body).await?;
                        StorageQuestion::Publisher(body)
                    }
                    _ => break,
                };
                let answer = connected(&mut self.0, confirm(question)).await??;
                self.0.write_u8(u8::from(answer)).await?;
                tag = self.0.read_u8().await?;
            }
            let mut frame = vec![tag];
            frame.extend(read_bounded(&mut self.0, 3 + MAX_BODY).await?);
            decode_reply(&frame)
        })
        .await?
    }
}

impl Confirmation<'_> {
    pub(crate) async fn storage_request(&mut self) -> io::Result<Option<Vec<u8>>> {
        self.0.write_u8(READY).await?;
        let mut header = [0; 4];
        timeout(REVIEW, self.0.read_exact(&mut header)).await??;
        let [VERSION, 0, hi, lo] = header else {
            return Err(ErrorKind::InvalidData.into());
        };
        let length = usize::from(u16::from_be_bytes([hi, lo]));
        if length > MAX_BODY {
            return Err(ErrorKind::InvalidData.into());
        }
        if length == 0 {
            if !timeout(DEADLINE, read_frame(self.0)).await??.is_empty() {
                return Err(ErrorKind::InvalidData.into());
            }
            return Ok(None);
        }
        let mut body = vec![0; length];
        timeout(DEADLINE, self.0.read_exact(&mut body)).await??;
        Ok(Some(body))
    }

    pub(crate) async fn vault_reopened(&mut self, question: VaultQuestion) -> io::Result<bool> {
        self.0
            .write_u8(match question {
                VaultQuestion::Created => CREATED,
                VaultQuestion::Deleted => DELETED,
            })
            .await?;
        self.question_answer().await
    }

    pub(crate) async fn publisher_review(&mut self, review: &[u8]) -> io::Result<bool> {
        if !(1..=MAX_BODY).contains(&review.len()) {
            return Err(ErrorKind::InvalidInput.into());
        }
        self.0.write_u8(PUBLISHER).await?;
        self.0.write_u16(review.len() as u16).await?;
        self.0.write_all(review).await?;
        self.question_answer().await
    }

    async fn question_answer(&mut self) -> io::Result<bool> {
        match timeout(REVIEW, self.0.read_u8()).await?? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(ErrorKind::InvalidData.into()),
        }
    }
}
