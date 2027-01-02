//! Keep the selected stream across review and vault questions. The caller sends a
//! bounded operation after review, not a key or an unlocked store. EOF or
//! unexpected input during work cancels it, never authorizes a retry.

use super::*;
use sha2::{Digest, Sha256};

pub(super) const HEADER: [u8; 4] = [b'A', VERSION, 0, 0];
const CREATED: u8 = b'V';
const DELETED: u8 = b'D';
const PUBLISHER: u8 = b'P';
const FOLDER: u8 = b'S';
const LARGE_REQUEST: [u8; 4] = [VERSION, FOLDER, 0, 0];
// 4,096 exclusions of up to 4 KiB, plus locations, settings and framing.
const MAX_FOLDER_REQUEST: usize = 17 << 20;
// Two sets of 4,096 paths, up to 4,096 exclusions, and bounded comparisons.
const MAX_FOLDER_REVIEW: usize = 64 << 20;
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
    Folder(Vec<u8>),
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
    /// Only READY invites a setup decision on this same stream. Any
    /// ordinary reply ends the exchange, including a failed key lookup.
    pub(crate) async fn check_setup(&mut self, body: &[u8]) -> io::Result<Option<Reply>> {
        timeout(REVIEW, async {
            write_request(&mut self.0, body).await?;
            let tag = self.0.read_u8().await?;
            if tag == READY {
                return Ok(None);
            }
            self.finish(tag).await.map(Some)
        })
        .await?
    }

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
            write_request(&mut self.0, body).await?;
            let mut tag = self.0.read_u8().await?;
            // At most one review and two vault changes.
            for _ in 0..3 {
                let mut binding = None;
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
                    FOLDER => {
                        let body = read_chunks(&mut self.0, MAX_FOLDER_REVIEW).await?;
                        binding = Some(Sha256::digest(&body));
                        StorageQuestion::Folder(body)
                    }
                    _ => break,
                };
                let answer = connected(&mut self.0, confirm(question)).await??;
                self.0.write_u8(u8::from(answer)).await?;
                if answer && let Some(binding) = binding {
                    self.0.write_all(&binding).await?;
                }
                tag = self.0.read_u8().await?;
            }
            self.finish(tag).await
        })
        .await?
    }

    async fn finish(&mut self, tag: u8) -> io::Result<Reply> {
        let mut frame = vec![tag];
        frame.extend(read_bounded(&mut self.0, 3 + MAX_BODY).await?);
        decode_reply(&frame)
    }
}

async fn write_request(stream: &mut UnixStream, body: &[u8]) -> io::Result<()> {
    if body.len() <= MAX_BODY {
        return write_body(stream, VERSION, 0, body).await;
    }
    stream.write_all(&LARGE_REQUEST).await?;
    write_chunks(stream, body, MAX_FOLDER_REQUEST).await
}

async fn write_chunks(stream: &mut UnixStream, body: &[u8], limit: usize) -> io::Result<()> {
    if !(1..=limit).contains(&body.len()) {
        return Err(ErrorKind::InvalidInput.into());
    }
    stream.write_u32(body.len() as u32).await?;
    for frame in body.chunks(MAX_BODY) {
        stream.write_u16(frame.len() as u16).await?;
        stream.write_all(frame).await?;
    }
    Ok(())
}

async fn read_chunks(stream: &mut UnixStream, limit: usize) -> io::Result<Vec<u8>> {
    let length = stream.read_u32().await? as usize;
    if !(1..=limit).contains(&length) {
        return Err(ErrorKind::InvalidData.into());
    }
    let mut body = Vec::new();
    while body.len() < length {
        let size = usize::from(stream.read_u16().await?);
        if size != MAX_BODY.min(length - body.len()) {
            return Err(ErrorKind::InvalidData.into());
        }
        let start = body.len();
        body.resize(start + size, 0);
        stream.read_exact(&mut body[start..]).await?;
    }
    Ok(body)
}

impl Confirmation<'_> {
    pub(crate) async fn storage_request(&mut self) -> io::Result<Option<Vec<u8>>> {
        self.0.write_u8(READY).await?;
        let mut header = [0; 4];
        timeout(REVIEW, self.0.read_exact(&mut header)).await??;
        if header == LARGE_REQUEST {
            let body = timeout(DEADLINE, read_chunks(self.0, MAX_FOLDER_REQUEST)).await??;
            if body.len() <= MAX_BODY {
                return Err(ErrorKind::InvalidData.into());
            }
            return Ok(Some(body));
        }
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

    /// A positive answer must name the entire review on this exchange.
    /// Neither a prefix nor a queued bare "yes" authorizes the write.
    pub(crate) async fn folder_review(&mut self, review: &[u8]) -> io::Result<bool> {
        self.0.write_u8(FOLDER).await?;
        write_chunks(self.0, review, MAX_FOLDER_REVIEW).await?;
        if !self.question_answer().await? {
            return Ok(false);
        }
        let mut binding = [0; 32];
        timeout(DEADLINE, self.0.read_exact(&mut binding)).await??;
        if binding != <[u8; 32]>::from(Sha256::digest(review)) {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(true)
    }

    async fn question_answer(&mut self) -> io::Result<bool> {
        match timeout(REVIEW, self.0.read_u8()).await?? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(ErrorKind::InvalidData.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_truncated_or_oversized_folder_frame_never_reaches_confirmation() {
        for (total, size) in [
            (MAX_BODY + 1, MAX_BODY + 1),
            (MAX_FOLDER_REVIEW + 1, 1),
            (2, 2),
        ] {
            let (mut client, mut owner) = UnixStream::pair().unwrap();
            owner.write_u32(total as u32).await.unwrap();
            owner.write_u16(size as u16).await.unwrap();
            owner.write_u8(1).await.unwrap();
            owner.shutdown().await.unwrap();
            assert!(read_chunks(&mut client, MAX_FOLDER_REVIEW).await.is_err());
        }
    }

    #[tokio::test]
    async fn eof_and_a_yes_for_a_different_review_are_not_approval() {
        for answer in [false, true] {
            let (mut client, mut owner) = UnixStream::pair().unwrap();
            let show = async { Confirmation(&mut owner).folder_review(b"whole tree").await };
            let reply = async {
                assert_eq!(client.read_u8().await.unwrap(), FOLDER);
                assert_eq!(
                    read_chunks(&mut client, MAX_FOLDER_REVIEW).await.unwrap(),
                    b"whole tree"
                );
                if answer {
                    client.write_u8(1).await.unwrap();
                    client.write_all(&Sha256::digest(b"other")).await.unwrap();
                }
                client.shutdown().await.unwrap();
            };
            let (result, ()) = tokio::join!(show, reply);
            assert!(result.is_err());
        }
    }
}
