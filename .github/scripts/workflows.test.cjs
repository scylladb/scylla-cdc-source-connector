// Copyright (C) 2026 ScyllaDB
const {test} = require('node:test');
const assert = require('node:assert/strict');
const {readFileSync} = require('node:fs');
const {join} = require('node:path');
const yaml = require('js-yaml');

const workflow = yaml.load(readFileSync(join(__dirname, '../workflows/call_jira_sync.yml'), 'utf8'));
// These inspected conditions compare strings with lowercase literals. Actions
// ignores case in string comparisons; casefold these known fixture operands.
// This helper does not implement the general Actions expression language.
const routes = (action, label) => Object.entries(workflow.jobs).filter(([, job]) =>
  new Function('github', `return ${job.if}`)({event: {
    action: action.toLowerCase(), label: {name: label?.toLowerCase()}
  }})).map(([name]) => name);

test('Jira caller filters only exact omission-label add/remove events', () => {
  for (const action of ['labeled', 'unlabeled']) {
    for (const label of ['omit-from-release-notes', 'Omit-from-release-notes', 'OMIT-FROM-RELEASE-NOTES']) {
      assert.deepEqual(routes(action, label), []);
    }
    for (const label of ['bug', 'omit-from-release-notes-extra', 'OMIT-FROM-RELEASE-NOTES-extra']) {
      assert.deepEqual(routes(action, label), ['jira-sync']);
    }
  }
});

test('other Jira events reach the pinned shared workflow with its authentication', () => {
  for (const action of ['opened', 'edited', 'ready_for_review', 'review_requested', 'closed']) {
    assert.ok(workflow.on.pull_request_target.types.includes(action));
    assert.deepEqual(routes(action), ['jira-sync']);
  }
  const job = workflow.jobs['jira-sync'];
  // The shared workflow selects the Jira transition from the event action.
  assert.equal(job.with.caller_action, '${{ github.event.action }}');
  assert.match(job.uses,
    /^scylladb\/github-automation\/\.github\/workflows\/main_pr_events_jira_sync\.yml@[0-9a-f]{40}$/);
  assert.equal(job.secrets.caller_jira_auth, '${{ secrets.USER_AND_KEY_FOR_JIRA_AUTOMATION }}');
});
