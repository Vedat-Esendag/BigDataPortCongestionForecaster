import assert from "node:assert/strict";
import { test } from "node:test";
import { kindText, typeName } from "./groups.ts";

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
});
