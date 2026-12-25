//! What each method answers with: written by the node, read by the CLI.
//!
//! A field that can be `None` is `null` in the answer, never left out.

mod community;
mod group;
mod library;
mod node;

pub use community::{
    BookmarkRecord, BookmarkWritten, FoundBookmarks, Fulfilment, ItemBookmark, MemberComment,
    WishFulfilled, WishRecord, WishState, WishWritten, Wishes,
};
pub use group::{
    Approvals, Approved, Checked, Expulsion, FailedProbe, Member, Members, Pending,
    PendingProposal, PledgeChange, ProposalOutcome, ProtocolRaise, SuspectMember, Suspects,
    TicketIssued, UnderPledged, Withdrawal,
};
pub use library::{
    Added, DownloadStarted, DownloadTarget, ItemAvailability, ItemHit, ItemPage, ItemRecord,
    ItemSummary, ItemWritten, MemberReview, Ratings, Reindexed,
};
pub use node::{ChecksStatus, NodeStatus, PeerSync, ProtocolStatus, StorageStatus, SyncStatus};
