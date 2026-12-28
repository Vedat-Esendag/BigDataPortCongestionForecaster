import assert from "node:assert/strict";
import { test } from "node:test";
import { kindText, LATE_COLOR, NO_ETA_TYPES, STATUS_COLOR, STATUS_LABEL, typeName } from "./groups.ts";

test("the group and the AIS type are both shown when they differ", () => {
  assert.equal(kindText("merchant", "Tanker"), "Merchant, Tanker");
  assert.equal(kindText("tugs_pilots", "Tug"), "Tugs and pilots, Tug");
});

test("the group is shown once when the AIS type says the same", () => {
  assert.equal(kindText("fishing", "Fishing"), "Fishing");
  assert.equal(kindText("dredging", "Dredging"), "Dredging");
  assert.equal(kindText("passenger", "passenger"), "Passenger");
});

test("a vessel that sent no type says so", () => {
  assert.equal(kindText("offshore_service", null), "Offshore and service, type not sent");
});

test("the ship type in plain words", () => {
  assert.equal(typeName("HSC"), "Fast craft");
  assert.equal(typeName("SAR"), "Rescue");
  assert.equal(typeName("Cargo"), "Cargo");
  assert.equal(typeName(null), "Type not received");
  assert.equal(typeName("Undefined"), "Type not received", "AIS type 0: the crew set none");
});

test("the four states, with the colours and words the page, the map and the side panel share", () => {
  assert.deepEqual(STATUS_COLOR, { heading_in: "#E39B00", waiting_off_port: "#B4502A", leaving: "#75629E", in_port: "#2B6A93" });
  assert.deepEqual(STATUS_LABEL, { heading_in: "Coming in", waiting_off_port: "Waiting off port", leaving: "Leaving", in_port: "In port" });
  assert.ok(!Object.values(STATUS_COLOR).includes(LATE_COLOR), "late has a colour of its own");
});

test("the harbour's own boats get no ETA", () => {
  assert.deepEqual([...NO_ETA_TYPES].sort(), ["Pilot", "Port tender", "SAR", "Tug"]);
});
