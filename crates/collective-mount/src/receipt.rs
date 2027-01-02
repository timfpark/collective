//! Match an exact mountinfo row, including the fresh source name. The
//! harness generates ASCII path components with no mountinfo escapes.

use std::io;

use crate::MAX_READ;

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct Receipt {
    pub id: u64,
    pub restricted: bool,
}

pub(crate) fn find(
    table: &str,
    destination: &str,
    source: &str,
    uid: u32,
    expected: Option<u64>,
) -> io::Result<Option<Receipt>> {
    let invalid = || io::Error::other("UNKNOWN: mount identity changed");
    let mut found = None;
    for line in table.lines() {
        let (left, right) = line.split_once(" - ").ok_or_else(invalid)?;
        let mut fields = left.split_ascii_whitespace();
        let id: u64 = fields
            .next()
            .ok_or_else(invalid)?
            .parse()
            .map_err(|_| invalid())?;
        let path = fields.nth(3).ok_or_else(invalid)?;
        let flags = fields.next().ok_or_else(invalid)?;
        let mut fields = right.split_ascii_whitespace();
        let kind = fields.next().ok_or_else(invalid)?;
        let name = fields.next().ok_or_else(invalid)?;
        let options = fields.next().ok_or_else(invalid)?;
        if path != destination && source != name && expected != Some(id) {
            continue;
        }
        let has = |key: &str| options.split(',').any(|value| value == key);
        if found.is_some()
            || path != destination
            || expected.is_some_and(|expected| expected != id)
            || kind != "fuse.collective-trial"
            || name != source
            || !has(&format!("user_id={uid}"))
        {
            return Err(invalid());
        }
        let restricted = ["ro", "nosuid", "nodev", "noexec"]
            .iter()
            .all(|flag| flags.split(',').any(|value| value == *flag))
            && has("default_permissions")
            && has(&format!("max_read={MAX_READ}"))
            && !has("allow_other")
            && !has("allow_root");
        found = Some(Receipt { id, restricted });
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distinguish_unsafe_flags_from_an_unrelated_or_replaced_mount() {
        let row = "84 20 0:1 / /run/user/5/test ro,nodev,nosuid,noexec shared:3 - fuse.collective-trial test ro,user_id=5,group_id=8,default_permissions,max_read=131072";
        let check = |table: &str| find(table, "/run/user/5/test", "test", 5, Some(84));
        assert_eq!(
            check(row).unwrap(),
            Some(Receipt {
                id: 84,
                restricted: true
            })
        );
        assert_eq!(check("20 1 0:2 / / rw - rootfs none rw").unwrap(), None);
        for changed in [
            row.replace("84 ", "85 "),
            row.replace("user_id=5", "user_id=50"),
            row.replace("/test", "/other"),
            row.replace("fuse.collective-trial", "fuse.other"),
            row.replace(" test ", " other "),
            format!("{row}\n{row}"),
        ] {
            assert!(check(&changed).is_err());
        }
        for flag in [
            "ro,",
            "nodev",
            "nosuid",
            "noexec",
            "default_permissions",
            "max_read=131072",
        ] {
            assert!(!check(&row.replace(flag, "")).unwrap().unwrap().restricted);
        }
        assert!(
            !check(&format!("{row},allow_other"))
                .unwrap()
                .unwrap()
                .restricted
        );
    }
}
