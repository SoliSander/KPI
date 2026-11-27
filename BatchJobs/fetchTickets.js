process.env.NODE_TLS_REJECT_UNAUTHORIZED = "0";

const fs = require("fs");
const axios = require("axios");

// ===== CONFIG =====
const JIRA_BASE_URL = "https://jira.sm-ms.lan";
const PAT_TOKEN = "";

const JQL =
  'assignee in (membersOf(300IT_GE_SSGZ)) AND (category = BUS OR project = "BKL7 - HEALTHCARE GENERAL (SSGZ)") AND createdDate >= "2025/01/01" AND createdDate <= "2025/08/31" ORDER BY createdDate ASC';

const MAX_RESULTS = 50;
// ==================

async function fetchAllIssues() {
  let startAt = 0;
  let total = 0;
  let allIssues = [];

  do {
    console.log(`Fetching issues ${startAt} - ${startAt + MAX_RESULTS}...`);

    const response = await axios.get(
      `${JIRA_BASE_URL}/rest/api/2/search`,
      {
        headers: {
          Authorization: `Bearer ${PAT_TOKEN}`,
          Accept: "application/json",
        },
        params: {
          jql: JQL,
          startAt,
          maxResults: MAX_RESULTS,
          expand: "names,schema",
        },
      }
    );

    const data = response.data;

    total = data.total;
    allIssues.push(...data.issues);

    console.log(
      `Retrieved ${allIssues.length}/${total} issues`
    );

    startAt += MAX_RESULTS;
  } while (allIssues.length < total);

  return allIssues;
}

async function main() {
  try {
    const issues = await fetchAllIssues();

    fs.writeFileSync(
      "jira-tickets.json",
      JSON.stringify(issues, null, 2),
      "utf8"
    );

    console.log(
      `✅ Saved ${issues.length} tickets to jira-tickets.json`
    );
  } catch (error) {
    console.error(
      "Error fetching Jira tickets:",
      error.response?.data || error.message
    );
  }
}

main();