import { fireEvent, render, screen, waitFor } from "@testing-library/svelte";
import { beforeEach, describe, expect, it, vi } from "vitest";

import NodePage from "./NodePage.svelte";
import {
  call,
  type CheckOutcome,
  type GroupSettings,
  type Members,
  type NodeStatus,
  RpcError,
  type Suspect,
  Unauthorised,
} from "./lib/rpc";
import { fakeListen } from "./testing";

vi.mock("./lib/rpc", async (original) => ({
  ...(await original<typeof import("./lib/rpc")>()),
  call: vi.fn(),
}));

const ME = "a".repeat(64);
const CAROL = "c".repeat(64);
const DAVE = "d".repeat(64);

/** Not the defaults, so each line shows the value it was given. */
const SETTINGS: GroupSettings = {
  replicas: 2,
  cap_bytes: 1_000_000_000_000,
  weight_step_bytes: 5_000_000_000,
  min_pledge_bytes: 50_000_000_000,
  pending_expiry: 64,
  settle_secs: 600,
  max_settle_secs: 7200,
  emergency_after_secs: 172_800,
  min_transfer_rate: 2_000_000,
  probes: true,
  probe_every_secs: 90,
  failure_window_secs: 86_400,
};

const STATUS: NodeStatus = {
  member: ME,
  group: "b".repeat(64),
  core: true,
  members: 2,
  core_group: [ME],
  changed_at: 4,
  raft: "Leader",
  leader: ME,
  followed_upto: null,
  pending: 1,
  settings: SETTINGS,
  protocol: { group: 1, supported: 1, core_not_speaking_next: [ME] },
  upgrade_required: null,
  custody: { items: 3, bytes: 120_000_000_000, pledge_bytes: 200_000_000_000, load_factor: 0.4567 },
  pins: { queued: 0, fetching: 0, failed: 0, waiting_for_room: 0, kept: 3, releasing: 0 },
  storage: {
    limit_bytes: 500_000_000_000,
    own_bytes: 1_500_000_000,
    custody_bytes: 120_000_000_000,
    emergency_bytes: 3_000_000_000,
    cache_bytes: 7_000_000,
    mandatory_over_limit: false,
    last_collection_at: null,
  },
  sync: { neighbours: [], last_sync: [] },
};

/** When a sync round finished, as a node answers it, and the moment it is. */
const FINISHED = 1790521054348270;
const FINISHED_AT = "2026-09-27T14:57:34.348Z";

function members(...extra: Members["members"]): Members {
  return {
    group: STATUS.group,
    changed_at: 4,
    members: [
      // A founder names nobody, themselves included.
      { member: ME, name: "", pledge_bytes: 1_500_000_000, required_pledge_bytes: 1_000_000_000, core: true, coverage: null, red: false },
      { member: CAROL, name: "carol", pledge_bytes: 0, required_pledge_bytes: 50_000_000_000, core: false, coverage: null, red: false },
      ...extra,
    ],
  };
}

/** What the node answers with, while the test lets it. */
let answer: { status: NodeStatus; members: Members; suspects?: Suspect[]; checked?: CheckOutcome };

/** Carol, failed by this node and by Dave: red. */
const CAROL_SUSPECTED: Suspect = {
  member: CAROL,
  name: "carol",
  red: true,
  failures: [
    {
      prober: DAVE,
      prober_name: "dave",
      item: "e".repeat(64),
      title: null,
      blob: "f".repeat(64),
      chunk: 7,
      in_a_row: 1,
      written: FINISHED,
    },
    {
      prober: ME,
      prober_name: "",
      item: "9".repeat(64),
      title: "Dune",
      blob: "8".repeat(64),
      chunk: 500,
      in_a_row: 2,
      written: FINISHED,
    },
  ],
};

/** The suspects section's own list items, nested ones left out. */
const suspectsListed = () => [...document.querySelectorAll("ul.suspects > li")];

/** Renders the page, and hands back what it hears the node through. */
function open() {
  const events = fakeListen();
  const onUnauthorised = vi.fn();
  const page = render(NodePage, { listen: events.listen, onUnauthorised });
  return { events, onUnauthorised, page };
}

/** The members table's rows, header left out, as their cells' text. */
const cells = () =>
  screen
    .getAllByRole("row")
    .slice(1)
    .map((row) => [...row.querySelectorAll("td")].map((cell) => cell.textContent?.trim()));

/**
 * Matches a `tag` whose whole text, however many pieces it was rendered in,
 * is `text`.
 */
function wholly(tag: string, text: string) {
  return (_: string, element: Element | null) =>
    element?.tagName.toLowerCase() === tag &&
    element.textContent?.replace(/\s+/g, " ").trim() === text;
}

/** What the section headed `heading` says, term by term. */
function described(heading: string): Record<string, string | null | undefined> {
  const section = screen.getByRole("heading", { name: heading }).closest("section");
  return Object.fromEntries(
    [...(section?.querySelectorAll("dt") ?? [])].map((term) => [
      term.textContent,
      term.nextElementSibling?.textContent?.replace(/\s+/g, " ").trim(),
    ]),
  );
}

describe("the node page", () => {
  beforeEach(() => {
    answer = { status: STATUS, members: members() };
    vi.mocked(call).mockReset();
    vi.mocked(call).mockImplementation((async (method: string) => {
      switch (method) {
        case "node.status":
          return answer.status;
        case "group.suspects":
          return { suspects: answer.suspects ?? [] };
        case "group.check":
          return { outcome: answer.checked ?? null };
        case "group.pledge_set":
          return { under_pledged: null };
        default:
          return answer.members;
      }
    }) as typeof call);
  });

  it("loads when it opens, and shows the node and its members", async () => {
    open();

    await screen.findByText(ME);
    expect(screen.getByText(STATUS.group ?? "")).toBeTruthy();
    expect(screen.getByText(wholly("dd", "core — leader"))).toBeTruthy();
    expect(screen.getByText("1 proposal awaiting approval")).toBeTruthy();

    const rows = screen.getAllByRole("row").slice(1).map((row) => row.textContent);
    expect(rows).toHaveLength(2);
    expect(rows[0]).toContain("no name");
    expect(rows[0]).toContain("core (leader)");
    expect(rows[0]).toContain("1.5 GB");
    expect(rows[1]).toContain("carol");
    expect(rows[1]).toContain("follower");
    expect(rows[1]).toContain("0 B");
  });

  it("shows the settings the group was founded with", async () => {
    open();

    await screen.findByText("Group settings");
    const said = Object.fromEntries(
      [...document.querySelectorAll("section:nth-of-type(2) dt")].map((term) => [
        term.textContent,
        term.nextElementSibling?.textContent,
      ]),
    );
    expect(said).toEqual({
      "Copies of each item": "2, the adder's own included",
      "Weight cap": "1 TB",
      "Weight step": "5 GB",
      "Minimum pledge": "50 GB",
      "Custody follows membership": "after 10 minutes without a change, 2 hours at most; at once while fewer than 2 members pledge enough to keep copies",
      "Emergency copy": "after 2 days with one copy left",
      "Minimum transfer rate": "2 MB/s",
      Probes: "every 90 seconds",
      "Probe failures count for": "1 day",
      "Proposals wait": "64 changes for approval",
    });
  });

  it("says when the group does not probe", async () => {
    answer = { ...answer, status: { ...STATUS, settings: { ...SETTINGS, probes: false } } };
    open();

    await screen.findByText("Group settings");
    expect(screen.getByText(wholly("dd", "off"))).toBeTruthy();
  });

  it("shows no settings or protocol before there is a group", async () => {
    answer = { ...answer, status: { ...STATUS, group: null, settings: null, protocol: null } };
    open();

    await screen.findByText(ME);
    expect(screen.queryByText("Group settings")).toBeNull();
    expect(screen.queryByText("Protocol")).toBeNull();
  });

  it("shows the group's protocol, and nothing about raising it while this build speaks no newer one", async () => {
    open();

    await screen.findByText(ME);
    expect(screen.getByText("Protocol").nextElementSibling?.textContent).toBe("1");
  });

  it("says which core members a raise waits for, by name, once this build speaks a newer protocol", async () => {
    answer = {
      ...answer,
      status: { ...STATUS, protocol: { group: 1, supported: 2, core_not_speaking_next: [CAROL, DAVE] } },
    };
    open();

    await screen.findByText(ME);
    expect(screen.getByText("Protocol").nextElementSibling?.textContent).toBe(
      "1; this node speaks up to 2 — raising to 2 waits for carol, dddddddddddd…",
    );
  });

  it("says a raise is ready once every core member speaks the next protocol", async () => {
    answer = { ...answer, status: { ...STATUS, protocol: { group: 1, supported: 2, core_not_speaking_next: [] } } };
    open();

    await screen.findByText(ME);
    expect(screen.getByText("Protocol").nextElementSibling?.textContent).toBe(
      "1; this node speaks up to 2 — every core member speaks 2: raise it with distlib raise-protocol",
    );
  });

  it("shows each member's place in the catalogue's swarm", async () => {
    answer = {
      status: {
        ...STATUS,
        sync: {
          neighbours: [CAROL],
          last_sync: [
            { member: CAROL, finished: FINISHED, ok: true },
            { member: DAVE, finished: FINISHED, ok: false },
          ],
        },
      },
      members: members({ member: DAVE, name: "dave", pledge_bytes: 0, required_pledge_bytes: 0, core: false, coverage: null, red: false }),
    };
    open();

    await screen.findByText("dave");
    const [me, carol, dave] = cells();
    expect(me.slice(-2)).toEqual(["—", "—"]);
    expect(carol[6]).toBe("yes");
    expect(carol[7]).not.toContain("failed");
    expect(dave[6]).toBe("—");
    expect(dave[7]).toMatch(/ failed$/);
    const times = [...document.querySelectorAll("td time")].map((time) => time.getAttribute("datetime"));
    expect(times).toEqual([FINISHED_AT, FINISHED_AT]);
  });

  it("shows what this node keeps, against its storage limit", async () => {
    open();

    await screen.findByText("Storage");
    expect(described("Storage")).toEqual({
      Limit: "500 GB",
      "Added here": "1.5 GB",
      "Kept for the group": "120 GB",
      "Emergency copies": "3 GB",
      Cache: "7 MB",
    });
    expect(screen.getByText(/the cache goes first/)).toBeTruthy();
    expect(screen.queryByText(/over the limit on their own/)).toBeNull();
  });

  it("shows this node's pledge, what it is required to pledge, and its custody", async () => {
    open();

    await screen.findByText("Pledge and custody");
    expect(described("Pledge and custody")).toEqual({
      Pledge: "1.5 GB",
      Required: "1 GB",
      "Custodian of": "3 items, 120 GB",
      "Group load": "0.46",
    });
    expect(screen.queryByText(/below what its adds require/)).toBeNull();
    expect(screen.queryByText(/a copy short/)).toBeNull();
    expect(screen.queryByText(/more than this node's pledge/)).toBeNull();
    expect(screen.queryByText(/for room within the/)).toBeNull();
  });

  it("warns when custody is past this node's pledge", async () => {
    answer = {
      ...answer,
      status: { ...STATUS, custody: { ...STATUS.custody!, pledge_bytes: 100_000_000_000 } },
    };
    open();

    const warning = await screen.findByText(/more than this node's pledge/);
    expect(warning.textContent?.replace(/\s+/g, " ")).toContain("120 GB against 100 GB");
  });

  it("warns when this node's pledge is below what its adds require", async () => {
    const [me, carol] = members().members;
    answer = { ...answer, members: { ...members(), members: [{ ...me, required_pledge_bytes: 2_000_000_000 }, carol] } };
    open();

    await screen.findByText(/below what its adds require/);
    expect(described("Pledge and custody").Required).toBe("2 GB");
  });

  it("warns when the group's pledges do not cover every copy", async () => {
    answer = { ...answer, status: { ...STATUS, custody: { ...STATUS.custody!, load_factor: 1.25 } } };
    open();

    await screen.findByText(/some items are a copy short/);
    expect(described("Pledge and custody")["Group load"]).toBe("1.25");
  });

  it("says when custody is not worked out yet", async () => {
    answer = { ...answer, status: { ...STATUS, custody: null } };
    open();

    await screen.findByText("Pledge and custody");
    expect(described("Pledge and custody")).toMatchObject({
      "Custodian of": "not worked out yet",
      "Group load": "not worked out yet",
    });
  });

  it("says when no pledge weighs anything", async () => {
    answer = { ...answer, status: { ...STATUS, custody: { items: 0, bytes: 0, pledge_bytes: 0, load_factor: null } } };
    open();

    await screen.findByText("Pledge and custody");
    expect(described("Pledge and custody")).toMatchObject({
      "Custodian of": "0 items, 0 B",
      "Group load": "no pledge weighs anything yet",
    });
  });

  it("shows what each member is required to pledge, and who falls short", async () => {
    open();

    await screen.findByText("carol");
    const [me, carol] = cells();
    expect(me[4]).toBe("1 GB");
    expect(carol[4]).toBe("50 GB — short");
  });

  it("shows each member's coverage once there is something to cover", async () => {
    // Not judged; three of four; judged with nothing to hold of this node's.
    const [me, carol] = members().members;
    const dave = { member: DAVE, name: "dave", pledge_bytes: 0, required_pledge_bytes: 0, core: false, red: false };
    answer = {
      ...answer,
      members: {
        ...members(),
        members: [me, { ...carol, coverage: { expected: 4, announced: 3 } }, { ...dave, coverage: { expected: 0, announced: 0 } }],
      },
    };
    open();

    await screen.findByText("dave");
    expect(cells().map((row) => row[5])).toEqual(["—", "3 of 4", "—"]);
  });

  it("says what is kept is being counted until the node has counted it", async () => {
    const counting = { own_bytes: null, custody_bytes: null, emergency_bytes: null, cache_bytes: null };
    answer = { ...answer, status: { ...STATUS, storage: { ...STATUS.storage, ...counting } } };
    open();

    await screen.findByText("Storage");
    expect(described("Storage")).toEqual({
      Limit: "500 GB",
      "Added here": "counting…",
      "Kept for the group": "counting…",
      "Emergency copies": "counting…",
      Cache: "counting…",
    });
  });

  it("asks again until what is kept is counted", async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    try {
      const counting = { own_bytes: null, custody_bytes: null, emergency_bytes: null, cache_bytes: null };
      answer = { ...answer, status: { ...STATUS, storage: { ...STATUS.storage, ...counting } } };
      open();
      await screen.findByText("Storage");
      expect(described("Storage").Cache).toBe("counting…");

      answer = { ...answer, status: STATUS };
      await vi.advanceTimersByTimeAsync(2000);
      await waitFor(() => expect(described("Storage").Cache).toBe("7 MB"));

      const asked = vi.mocked(call).mock.calls.filter(([method]) => method === "node.status").length;
      await vi.advanceTimersByTimeAsync(10_000);
      expect(vi.mocked(call).mock.calls.filter(([method]) => method === "node.status")).toHaveLength(asked);
    } finally {
      vi.useRealTimers();
    }
  });

  it("says when there is no storage limit", async () => {
    answer = { ...answer, status: { ...STATUS, storage: { ...STATUS.storage, limit_bytes: null } } };
    open();

    await screen.findByText("Storage");
    expect(described("Storage").Limit).toBe("none");
    expect(screen.queryByText(/the cache goes first/)).toBeNull();
  });

  it("warns when what is added and kept for the group is over the limit alone", async () => {
    answer = {
      ...answer,
      status: { ...STATUS, storage: { ...STATUS.storage, mandatory_over_limit: true } },
    };
    open();

    await screen.findByText(/over the limit on their own/);
    expect(screen.queryByText(/the cache goes first/)).toBeNull();
  });

  it("warns when custody waits for room within the limit", async () => {
    answer = { ...answer, status: { ...STATUS, pins: { ...STATUS.pins, waiting_for_room: 2 } } };
    open();
    const warning = await screen.findByText(/wait for room/);
    expect(warning.textContent?.replace(/\s+/g, " ")).toContain("2 items this node is custodian of wait for room");
  });

  it.each([
    { type: "catalogue.item_added", item_id: "x" },
    { type: "download.finished", task_id: 1, item_id: "x" },
  ])("loads again on $type, which changes what is kept", async (event) => {
    const { events } = open();
    await screen.findByText("Storage");
    expect(described("Storage").Cache).toBe("7 MB");

    answer = { ...answer, status: { ...STATUS, storage: { ...STATUS.storage, cache_bytes: 9_000_000 } } };
    events.tell(event);

    await waitFor(() => expect(described("Storage").Cache).toBe("9 MB"));
  });

  it("loads again when the catalogue's swarm changes", async () => {
    const { events } = open();
    await screen.findByText("carol");
    expect(cells()[1][6]).toBe("—");

    answer = { ...answer, status: { ...STATUS, sync: { neighbours: [CAROL], last_sync: [] } } };
    events.tell({ type: "sync.status" });

    await waitFor(() => expect(cells()[1][6]).toBe("yes"));
  });

  it("loads again when the membership changes", async () => {
    const { events } = open();
    await screen.findByText("carol");

    answer = { status: STATUS, members: members({ member: DAVE, name: "dave", pledge_bytes: 0, required_pledge_bytes: 0, core: false, coverage: null, red: false }) };
    events.tell({ type: "membership.changed" });

    await screen.findByText("dave");
  });

  it("loads again on a resync: whatever was missed is covered by it", async () => {
    const { events } = open();
    await screen.findByText("carol");

    answer = { status: STATUS, members: members({ member: DAVE, name: "dave", pledge_bytes: 0, required_pledge_bytes: 0, core: false, coverage: null, red: false }) };
    events.tell({ type: "resync" });

    await screen.findByText("dave");
  });

  it("does not load again for news that changes nothing it shows", async () => {
    const { events } = open();
    await screen.findByText("carol");
    const asked = vi.mocked(call).mock.calls.length;

    events.tell({ type: "bookmark.changed", item_id: "x" });

    expect(call).toHaveBeenCalledTimes(asked);
  });

  it("loads again when a probe failure is recorded, and when it is cleared", async () => {
    const [me, carol] = members().members;
    const { events } = open();
    await screen.findByText("No member has failed a probe that still counts.");

    answer = { ...answer, members: { ...members(), members: [me, { ...carol, red: true }] }, suspects: [CAROL_SUSPECTED] };
    events.tell({ type: "probes.changed" });
    await screen.findByRole("button", { name: "Check now" });
    expect(cells()[1][0]).toBe("carol red");

    answer = { ...answer, members: members(), suspects: [] };
    events.tell({ type: "probes.changed" });
    await screen.findByText("No member has failed a probe that still counts.");
    expect(cells()[1][0]).toBe("carol");
  });

  it("sets this node's pledge, in GB, and loads again", async () => {
    open();
    await screen.findByText("Pledge and custody");
    const asked = vi.mocked(call).mock.calls.filter(([method]) => method === "node.status").length;

    await fireEvent.input(screen.getByLabelText("New pledge, in GB"), { target: { value: "0.016" } });
    await fireEvent.click(screen.getByRole("button", { name: "Set pledge" }));

    await screen.findByText("Pledged 16 MB.");
    expect(call).toHaveBeenCalledWith("group.pledge_set", { bytes: 16_000_000 });
    const loads = vi.mocked(call).mock.calls.filter(([method]) => method === "node.status").length;
    expect(loads).toBe(asked + 1);
  });

  it("says why a pledge was refused", async () => {
    open();
    await screen.findByText("Pledge and custody");
    vi.mocked(call).mockRejectedValueOnce(new RpcError(-32602, "below the group's minimum of 50000000000 bytes"));

    await fireEvent.input(screen.getByLabelText("New pledge, in GB"), { target: { value: "1" } });
    await fireEvent.click(screen.getByRole("button", { name: "Set pledge" }));

    await screen.findByText("below the group's minimum of 50000000000 bytes");
    expect(screen.queryByText(/^Pledged/)).toBeNull();
  });

  it("marks a red member in the members list", async () => {
    const [me, carol] = members().members;
    answer = { ...answer, members: { ...members(), members: [me, { ...carol, red: true }] } };
    open();

    await screen.findByText("carol");
    expect(cells().map((row) => row[0])).toEqual(["no name", "carol red"]);
  });

  it("says when no member is a suspect", async () => {
    open();

    await screen.findByText("No member has failed a probe that still counts.");
  });

  it("lists each suspect with every prober's latest failure", async () => {
    answer = { ...answer, suspects: [CAROL_SUSPECTED, { ...CAROL_SUSPECTED, member: DAVE, name: "", red: false, failures: [CAROL_SUSPECTED.failures[0]] }] };
    open();

    await screen.findAllByRole("button", { name: "Check now" });
    const listed = suspectsListed();
    expect(listed.map((suspect) => suspect.querySelector("strong")?.textContent)).toEqual(["carol", `${DAVE.slice(0, 12)}…`]);
    expect(listed.map((suspect) => suspect.querySelector(":scope > .failure")?.textContent ?? null)).toEqual(["red", null]);
    const failures = [...listed[0].querySelectorAll("li")].map((failure) => failure.textContent?.replace(/\s+/g, " ").trim());
    const when = new Date(FINISHED_AT).toLocaleString();
    expect(failures).toEqual([
      `by dave, ${when}: ${"e".repeat(12)}…, chunk 7, 1 in a row`,
      `by ${ME.slice(0, 12)}…, ${when}: Dune, chunk 500, 2 in a row`,
    ]);
    expect(screen.getByRole("link", { name: "Dune" }).getAttribute("href")).toContain("9".repeat(64));
  });

  it("checks a suspect now, says how it came out, and loads again", async () => {
    answer = { ...answer, suspects: [CAROL_SUSPECTED], checked: "failed" };
    open();
    await fireEvent.click(await screen.findByRole("button", { name: "Check now" }));

    await screen.findByText("failed");
    expect(call).toHaveBeenCalledWith("group.check", { member: CAROL });
    const loads = vi.mocked(call).mock.calls.filter(([method]) => method === "group.suspects");
    expect(loads.length).toBe(2);
  });

  it("says a check found nothing to probe, or could not be made", async () => {
    answer = { ...answer, suspects: [CAROL_SUSPECTED], checked: null };
    open();
    await fireEvent.click(await screen.findByRole("button", { name: "Check now" }));
    await screen.findByText("nothing of it held here to probe");

    answer = { ...answer, checked: "unreachable" };
    await fireEvent.click(screen.getByRole("button", { name: "Check now" }));
    await screen.findByText("could not be reached");

    vi.mocked(call).mockRejectedValueOnce(new RpcError(-32000, "the group was founded without probes"));
    await fireEvent.click(screen.getByRole("button", { name: "Check now" }));
    await screen.findByText("the group was founded without probes");
  });

  it("offers no check of this node itself", async () => {
    answer = { ...answer, suspects: [{ ...CAROL_SUSPECTED, member: ME }] };
    open();

    await waitFor(() => expect(suspectsListed()).toHaveLength(1));
    expect(screen.queryByRole("button", { name: "Check now" })).toBeNull();
  });

  it("hands a refused token up to whoever signs the tab in", async () => {
    vi.mocked(call).mockRejectedValue(new Unauthorised());
    const { onUnauthorised } = open();

    await waitFor(() => expect(onUnauthorised).toHaveBeenCalled());
  });

  it("shows any other failure", async () => {
    vi.mocked(call).mockRejectedValue(new RpcError(-32000, "the read model is not ready"));
    open();

    await screen.findByText("the read model is not ready");
  });

  it("stops listening when it is closed", () => {
    const { events, page } = open();
    expect(events.listening()).toBe(1);

    page.unmount();

    expect(events.listening()).toBe(0);
  });
});
