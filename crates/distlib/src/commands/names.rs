//! How the commands print members: by name and id.

use std::collections::HashMap;

use distlib_api::answers::Members;
use distlib_consensus::MemberRecord;
use distlib_core::MemberId;

/// The group's members by id, so a member is printed by name and id.
pub(super) struct MemberNames(HashMap<MemberId, String>);

impl MemberNames {
    pub(super) fn of(members: Members) -> Self {
        Self(
            members
                .members
                .into_iter()
                .map(|member| (member.member, member.name))
                .collect(),
        )
    }

    /// `member` by name and id, or by id alone when it has no name here.
    pub(super) fn named(&self, member: &MemberId) -> String {
        named(
            &member.to_string(),
            self.0.get(member).map_or("", String::as_str),
        )
    }

    /// Each of `members`, named, separated by commas.
    pub(super) fn join(&self, members: &[MemberId]) -> String {
        members
            .iter()
            .map(|member| self.named(member))
            .collect::<Vec<_>>()
            .join(", ")
    }
}

/// One member, named if they have a name.
pub(super) fn display(member: &MemberRecord) -> String {
    named(&member.member_id.to_string(), &member.display_name)
}

/// `name (id)`, or just the id for a member with no name.
pub(super) fn named(id: &str, name: &str) -> String {
    if name.is_empty() {
        id.to_owned()
    } else {
        format!("{name} ({id})")
    }
}

#[cfg(test)]
pub(super) mod tests {
    use distlib_api::answers::Member;
    use iroh::SecretKey;

    use super::*;

    #[test]
    fn an_item_names_its_members_and_gives_the_id_of_one_it_does_not_know() {
        let [dave, erin, unknown] = [4, 5, 6].map(an_id);
        let names = names_of(&[(dave, "dave"), (erin, "erin")]);
        assert_eq!(names.named(&dave), format!("dave ({dave})"));
        assert_eq!(names.named(&unknown), unknown.to_string());
        assert_eq!(
            names.join(&[erin, dave]),
            format!("erin ({erin}), dave ({dave})")
        );
    }

    /// A member as `group.members` lists it, with nothing to say about it.
    pub(in crate::commands) fn member(member: MemberId, name: &str) -> Member {
        Member {
            member,
            name: name.to_owned(),
            pledge_bytes: 0,
            required_pledge_bytes: 0,
            core: false,
            coverage: None,
            red: false,
        }
    }

    pub(in crate::commands) fn names_of(members: &[(MemberId, &str)]) -> MemberNames {
        MemberNames::of(Members {
            members: members.iter().map(|(id, name)| member(*id, name)).collect(),
            ..Members::default()
        })
    }

    pub(in crate::commands) fn an_id(byte: u8) -> MemberId {
        MemberId::from(SecretKey::from_bytes(&[byte; 32]).public())
    }
}
