//! Only the caller reads the terminal. Keep its exact approval even when
//! the connection disappears before the durable receipt comes back.

use std::io;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use super::super::{args::visible, prompt};
use super::{Console, Error, Request, Save, Status, Target, Terminal, Ticket, valid_path};

pub(super) struct Caller<'a>(pub &'a mut Option<Ticket>);

impl Terminal for Caller<'_> {
    async fn ask(&mut self, message: &str) -> Result<String, Error> {
        Console.ask(message).await
    }

    fn approved_save(&mut self, ticket: Ticket) {
        *self.0 = Some(ticket);
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::session::storage) struct Review {
    pub(super) target: Target,
    pub(super) request: Request,
    pub(super) ticket: Ticket,
    pub(super) previous: Option<u64>,
    pub(super) folder: PathBuf,
    pub(super) text: String,
}

impl Review {
    pub(in crate::session::storage) fn validate(
        &self,
        target: &Target,
        request: &Request,
    ) -> io::Result<Status> {
        let Save::Review { operation, .. } = request.intent else {
            return Err(io::ErrorKind::InvalidData.into());
        };
        if &self.target != target
            || &self.request != request
            || self.ticket.operation != operation
            || self.previous == Some(0)
            || self.previous.unwrap_or(0).checked_add(1) != Some(self.ticket.number)
            || !valid_path(&self.folder)
            || !request.caller.starts_with(&self.folder)
            || !self
                .text
                .starts_with(&format!("Folder: {:?} | ", self.folder))
            || !self.text.lines().all(visible)
            || !self
                .text
                .lines()
                .next_back()
                .is_some_and(|line| line.starts_with("Excluded: "))
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(Status::Saved(self.ticket))
    }

    pub(in crate::session::storage) async fn ask(
        &self,
        tty: &mut impl Terminal,
    ) -> io::Result<bool> {
        let Save::Review { note, .. } = &self.request.intent else {
            return Err(io::ErrorKind::InvalidData.into());
        };
        let number = self.ticket.number;
        let previous = match self.previous {
            None => "First save".to_owned(),
            Some(last) => format!("Last edition: {last}"),
        };
        let notice = format!(
            "Account: {:?} | {previous}\n{}Note: {note:?}\n\
             Public format, protected locally. No sharing, publication or donation.\n\
             Save edition {number} on this computer only? [y/N] ",
            self.target.account, self.text,
        );
        let answer = tty
            .ask(&notice)
            .await
            .map_err(|_| io::ErrorKind::Interrupted)?;
        if !prompt::yes(&answer) {
            return Ok(false);
        }
        tty.approved_save(self.ticket);
        Ok(true)
    }
}
