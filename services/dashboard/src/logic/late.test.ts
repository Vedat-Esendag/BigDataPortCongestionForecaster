import assert from "node:assert/strict";
import { test } from "node:test";
import { GAUGE, LATE_MIN, ON_TIME_MIN, OUT_OF_DATE_MIN } from "../settings.ts";
import {
  dial, fineText, gapText, gauge, gaugeText, judge, levelOf, needle, smallerText, unjudgedText, type Verdict,
} from "./late.ts";

// A ship whose own ETA is 12:00 UTC, with ours `gap` minutes later
const at = (gap: number) =>
  judge({ crew_eta: "2026-12-15T12:00:00Z", eta: new Date(Date.UTC(2026, 11, 15, 12, gap)).toISOString() });

test("late is more than LATE_MIN after the ship's own ETA", () => {
  assert.equal(at(LATE_MIN).verdict, "later");
  assert.equal(at(LATE_MIN + 1).verdict, "late");
  assert.equal(at(-LATE_MIN - 1).verdict, "early");
});

test("a ship's own ETA more than OUT_OF_DATE_MIN away is out of date, either way, and not late", () => {
  assert.equal(at(OUT_OF_DATE_MIN).verdict, "late");
  assert.equal(at(OUT_OF_DATE_MIN + 1).verdict, "out_of_date");
  assert.equal(at(-OUT_OF_DATE_MIN).verdict, "early");
  assert.equal(at(-OUT_OF_DATE_MIN - 1).verdict, "out_of_date");
});

test("less than ON_TIME_MIN apart is on time, either way", () => {
  assert.deepEqual([at(0), at(ON_TIME_MIN - 1), at(1 - ON_TIME_MIN)].map((j) => j.verdict), ["on_time", "on_time", "on_time"]);
  assert.equal(at(ON_TIME_MIN).verdict, "later");
  assert.equal(at(-ON_TIME_MIN).verdict, "early");
});

test("without one of the two ETAs a ship is not judged", () => {
  assert.equal(judge({ crew_eta: null, eta: "2026-12-15T12:00:00Z" }).verdict, "no_eta");
  assert.equal(judge({ crew_eta: "2026-12-15T12:00:00Z", eta: null }).verdict, "not_predicted");
  assert.equal(judge(undefined).verdict, "not_predicted");
});

test("the gap is in whole minutes between the two times shown", () => {
  // FIRMUS in the run of 15 Dec 18:15: 13:00 against 18:31 Danish time
  assert.equal(gapText(judge({ crew_eta: "2026-12-15T12:00:00Z", eta: "2026-12-15T17:31:40Z" })), "5 h 31 late");
  // 13:00 against 14:01 on the page is 61 minutes, though the seconds make it 60 minutes and 20 seconds
  assert.equal(judge({ crew_eta: "2026-12-15T12:00:50Z", eta: "2026-12-15T13:01:10Z" }).gap, 61);
});

test("the gap in words", () => {
  assert.equal(gapText({ verdict: "late", gap: 78 }), "1 h 18 late");
  assert.equal(gapText({ verdict: "later", gap: 60 }), "1 h later");
  assert.equal(gapText({ verdict: "later", gap: 9 }), "9 min later");
  assert.equal(gapText({ verdict: "early", gap: -127 }), "2 h 07 early");
  assert.equal(gapText({ verdict: "on_time", gap: -3 }), "on time");
  for (const verdict of ["out_of_date", "no_eta", "not_predicted"] as const) assert.equal(gapText({ verdict, gap: null }), "");
});

const ships = (n: number, verdict: Verdict, merchant = true) => Array.from({ length: n }, () => ({ verdict, merchant }));

// The gauge works for any limits: once with those in the settings, once with yellow from 1 on
for (const limits of [GAUGE, { ...GAUGE, yellow: 1 }]) {
  const { yellow, red } = limits;
  const level = (...groups: ReturnType<typeof ships>[]) => gauge(groups.flat(), limits).level;

  test(`gauge ${yellow}/${red}: the colour changes at each limit`, () => {
    assert.equal(level(), "green");
    assert.equal(level(ships(yellow - 1, "late")), "green");
    assert.equal(level(ships(yellow, "late")), "yellow");
    assert.equal(level(ships(red - 1, "late")), "yellow");
    assert.equal(level(ships(red, "late")), "red");
    assert.equal(level(ships(red + 9, "late")), "red");
  });

  test(`gauge ${yellow}/${red}: only late merchant ships count`, () => {
    const g = gauge([ships(red, "late", false), ships(red, "later"), ships(red, "early"), ships(red, "on_time")].flat(), limits);
    assert.deepEqual([g.level, g.late, g.smallerLate], ["green", 0, red]);
  });

  test(`gauge ${yellow}/${red}: grey when the ships that can't be judged could change the colour`, () => {
    for (const why of ["no_eta", "out_of_date", "not_predicted"] as const) {
      assert.equal(level(ships(yellow - 1, "late"), ships(1, why)), null, `green could be yellow: ${why}`);
      assert.equal(level(ships(yellow, "late"), ships(red - yellow, why)), null, `yellow could be red: ${why}`);
      assert.equal(level(ships(yellow, why)), null, `none late, but it could be yellow: ${why}`);
    }
  });

  test(`gauge ${yellow}/${red}: not grey when they can't change it`, () => {
    assert.equal(level(ships(yellow - 1, "no_eta")), "green");
    assert.equal(level(ships(yellow, "late"), ships(red - yellow - 1, "no_eta")), "yellow");
    assert.equal(level(ships(red, "late"), ships(9, "out_of_date")), "red");
    assert.equal(level(ships(red + 9, "no_eta", false)), "green", "smaller ships don't count");
  });

  test(`gauge ${yellow}/${red}: the needle points into the colour of its number`, () => {
    const { arcs, top } = dial(limits);
    assert.deepEqual([arcs[0].from, arcs[2].to], [0, top], "the arcs fill the dial");
    assert.deepEqual([arcs[0].to, arcs[1].to], [arcs[1].from, arcs[2].from], "without a gap");
    for (let late = 0; late <= red + 5; late += 1) {
      const n = needle(late, limits);
      const arc = arcs.find((a) => n > a.from && n < a.to);
      assert.equal(arc?.level, levelOf(late, limits), `${late} late`);
    }
  });
}

test("the line under the gauge follows the limits", () => {
  assert.equal(fineText({ yellow: 3, red: 5 }), "Our limits: yellow from 3, red from 5.");
  assert.equal(fineText({ yellow: 1, red: 5 }), "Our limits: yellow from 1, red from 5.");
});

test("why merchant ships can't be judged, and the smaller ships", () => {
  const why = (...groups: ReturnType<typeof ships>[]) => unjudgedText(gauge(groups.flat()));
  assert.equal(why(ships(1, "late")), null);
  assert.equal(why(ships(3, "no_eta", false)), null, "smaller ships are not in this line");
  assert.equal(why(ships(1, "no_eta")), "1 incoming merchant ship can't be judged: no ETA sent.");
  assert.equal(why(ships(1, "out_of_date")), "1 incoming merchant ship can't be judged: its ETA is out of date.");
  assert.equal(why(ships(1, "not_predicted")), "1 incoming merchant ship can't be judged: not predicted.");
  assert.equal(why(ships(1, "no_eta"), ships(1, "out_of_date")), "2 incoming merchant ships can't be judged: 1 sent no ETA, 1 is out of date.");
  assert.equal(why(ships(2, "out_of_date"), ships(3, "not_predicted")), "5 incoming merchant ships can't be judged: 2 are out of date, 3 are not predicted.");
  assert.equal(smallerText(gauge([])), null);
  assert.equal(smallerText(gauge(ships(1, "late", false))), "+ 1 smaller ship late");
  assert.equal(smallerText(gauge(ships(2, "late", false))), "+ 2 smaller ships late");
});

test("the words beside the dial, for each colour", () => {
  const limits = { yellow: 3, red: 5 };
  const words = (...groups: ReturnType<typeof ships>[]) => gaugeText("current", gauge(groups.flat(), limits), "", limits);
  assert.deepEqual(words(ships(1, "late"), ships(1, "late", false)), {
    level: "green", title: "1 merchant ship late", action: "Normal crew is enough",
    note: "+ 1 smaller ship late. Our limits: yellow from 3, red from 5.",
  });
  assert.deepEqual(words(ships(3, "late")).action, "Get extra people ready");
  assert.deepEqual(words(ships(5, "late")).action, "Call in more people");
  assert.equal(words().title, "0 merchant ships late");
  assert.equal(
    words(ships(1, "no_eta")).note,
    "Our limits: yellow from 3, red from 5. 1 incoming merchant ship can't be judged: no ETA sent.",
  );
});

test("the gauge never says 0 late when it does not know", () => {
  const limits = { yellow: 1, red: 5 };
  const one = gauge([...ships(1, "no_eta"), ...ships(2, "late", false)], limits);
  assert.deepEqual(gaugeText("current", one, "", limits), {
    level: null, title: "Late ships unknown", action: "",
    note: "1 incoming merchant ship can't be judged: no ETA sent. + 2 smaller ships late.",
  });
  const none = gauge([], limits);
  assert.deepEqual(gaugeText("paused", none, ""), { level: null, title: "Late ships unknown", action: "", note: "The ETAs are paused." });
  assert.deepEqual(gaugeText("failed", none, ""), { level: null, title: "Late ships unknown", action: "", note: "The ETAs could not be loaded." });
  assert.deepEqual(gaugeText("no_ships", none, "No ships in this run."), { level: null, title: "Late ships unknown", action: "", note: "No ships in this run." });
  assert.deepEqual(gaugeText("loading", none, ""), { level: null, title: "Loading the ETAs", action: "", note: "" });
});
