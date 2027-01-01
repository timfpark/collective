//! A bounded, structured question for the calling terminal. No provider
//! locator, key, local commit, signature or free-form provider text in it.

use std::io;
use std::path::PathBuf;

use collective_object::public_collection::{Authority, Key, decode_collection_text};
use collective_object::{Cid, FormatPolicy::DurableOnly};
use collective_storage_fs::signing::SigningProvider;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::super::{Terminal, args::valid_path, prompt};
use super::{
    Approval, Destination, Failure, Owner, Request, Result, Roster, Status, Target,
    records::valid_selection,
};

#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
enum Kind {
    New,
    Existing,
    Bound,
    Replacement,
    Discard,
    Endorse,
    External,
}

fn fingerprint(key: &Key) -> String {
    format!("{:x}", Sha256::digest(key))
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::session::storage) struct Review {
    account: PathBuf,
    folder: PathBuf,
    edition: u64,
    subtree: String,
    kind: Kind,
    collection: String,
    epoch: u64,
    policy: String,
    publisher: String,
    governor: String,
    offline: String,
    replacement: Option<String>,
}

impl Kind {
    fn for_request(request: &Request, active: bool) -> Self {
        match request.destination {
            Destination::New { .. } => Self::New,
            Destination::Existing { .. } if !active => Self::Existing,
            Destination::Existing { .. } | Destination::Reopen { .. } => Self::Bound,
            Destination::PrepareReplacement { .. } => Self::Replacement,
            Destination::DiscardReplacement { .. } => Self::Discard,
            Destination::Recover {
                endorsement: Approval::Daily,
                ..
            } => Self::Endorse,
            Destination::Recover {
                endorsement: Approval::Detached(_),
                ..
            } => Self::External,
        }
    }
}

impl Review {
    pub(in crate::session::storage) fn validate(
        &self,
        target: &Target,
        request: &Request,
    ) -> io::Result<Status> {
        let expected = request
            .destination
            .id()
            .map_err(|_| io::ErrorKind::InvalidInput)?;
        let actual = decode_collection_text(&self.collection, DurableOnly)
            .map_err(|_| io::ErrorKind::InvalidData)?;
        let mut hashes = [&self.publisher, &self.governor, &self.offline]
            .into_iter()
            .chain(&self.replacement);
        if self.account != target.account
            || self.folder != request.folder
            || self.edition != request.edition
            || self.edition == 0
            || self.subtree != request.subtree
            || !valid_path(&self.folder)
            || !valid_selection(&self.subtree)
            || self.kind != Kind::for_request(request, self.kind == Kind::Bound)
            || expected.is_some_and(|id| id != actual)
            || matches!(request.destination, Destination::New { offline } if self.epoch != 0 || fingerprint(&offline) != self.offline)
            || self.replacement.is_some() != request.destination.recovery()
            || Cid::from_text_with_policy(&self.policy, DurableOnly).is_err()
            || !hashes.all(|hash| {
                hash.len() == 64 && hash.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
            })
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(match self.kind {
            Kind::New | Kind::Existing => Status::Prepared,
            Kind::Bound => Status::Reopened,
            Kind::Replacement => Status::AwaitingEndorsement,
            Kind::Discard => Status::Discarded,
            Kind::Endorse | Kind::External => Status::Recovered,
        })
    }

    pub(in crate::session::storage) async fn ask(
        &self,
        tty: &mut impl Terminal,
    ) -> io::Result<bool> {
        let (destination, question) = match self.kind {
            Kind::New => (
                "New collection",
                "Prepare these keys and approve binding this saved selection at first release?",
            ),
            Kind::Existing => (
                "Existing authorized collection",
                "Approve binding this saved selection at first release?",
            ),
            Kind::Bound => (
                "Already bound collection",
                "Continue with this verified publisher?",
            ),
            Kind::Replacement => (
                "Publisher recovery",
                "A governance endorsement will still be needed. Prepare the replacement key only?",
            ),
            Kind::Discard => (
                "Publisher recovery",
                "Continue only if neither governor has endorsed this policy. No keys will be deleted.\n\
                 Discard this pending replacement?",
            ),
            Kind::Endorse => (
                "Publisher recovery",
                "Sign this successor policy with the daily governor and replace the lost publisher?",
            ),
            Kind::External => (
                "Publisher recovery",
                "Install this externally endorsed successor policy and replace the lost publisher?",
            ),
        };
        let mut notice = format!(
            "Account: user {} | {}\nFolder: {} | Edition {} | Saved selection: {}/\n\
             {destination}: {}\nPolicy: {} | Epoch {}\n\
             Publisher (SHA-256): {}\nRecovery: either of two governors (SHA-256)\n\
             Daily: {}\nOffline: {} (verify against the separately held key)\n",
            rustix::process::geteuid().as_raw(),
            self.account.display(),
            self.folder.display(),
            self.edition,
            self.subtree,
            self.collection,
            self.policy,
            self.epoch,
            self.publisher,
            self.governor,
            self.offline,
        );
        if let Some(replacement) = &self.replacement {
            notice.push_str(&format!("Proposed publisher (SHA-256): {replacement}\n"));
        }
        notice.push_str("Audience: public. Anyone can copy released files.\n\
                         No release signing, disclosure, announcement, sharing or donation approved here.\n");
        notice.push_str(question);
        notice.push_str(" [y/N] ");
        let answer = tty
            .ask(&notice)
            .await
            .map_err(|_| io::ErrorKind::Interrupted)?;
        Ok(prompt::yes(&answer))
    }
}

impl<P: SigningProvider> Owner<'_, P> {
    pub(super) fn confirm(
        &self,
        request: &Request,
        authority: &Authority,
        roster: &Roster,
        active: bool,
        replacement: Option<Key>,
    ) -> Result<()> {
        let review = Review {
            account: self.target.account.clone(),
            folder: request.folder.clone(),
            edition: request.edition,
            subtree: request.subtree.clone(),
            kind: Kind::for_request(request, active),
            collection: authority.collection.to_text(),
            epoch: authority.epoch,
            policy: authority.policy.to_text(),
            publisher: fingerprint(&roster.publisher),
            governor: fingerprint(&roster.governor),
            offline: fingerprint(&roster.offline),
            replacement: replacement.as_ref().map(fingerprint),
        };
        review
            .validate(self.target, request)
            .map_err(|_| Failure::ReviewChanged)?;
        self.work.review(review)
    }
}
