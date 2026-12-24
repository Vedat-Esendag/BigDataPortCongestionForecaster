// The limits of the Now page, all in one place. The texts, the gauge and the tests read them from
// here. Times are in minutes.

// A ship is late when our ETA is more than this after its own.
export const LATE_MIN = 60;

// When the two ETAs are further apart than this, either way, the ship's own is out of date.
export const OUT_OF_DATE_MIN = 360;

// Closer together than this is on time.
export const ON_TIME_MIN = 5;

// The late gauge turns yellow and red from this many late merchant ships on. Both can change: the
// port has not confirmed them.
export const GAUGE = { yellow: 3, red: 5 };

// The positions and the ETA runs count as stale when the newest is older than this.
export const STALE_MIN = 30;

// How many stored ETA runs the page loads to find those worth replaying. The API gives at most 2000.
export const RUNS_LOADED = 2000;

// How many of those get a button.
export const RUN_BUTTONS = 15;
