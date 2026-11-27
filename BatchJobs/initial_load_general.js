const fs = require("fs");
const minimist = require("minimist");
const { loadFactTableV2 } = require("./loadFact");

// ---------------------------
// Parse command-line arguments
// ---------------------------
const args = minimist(process.argv.slice(2), {
    alias: {
        i: "input",
    }
});

if (!args.input) {
    console.error("Usage: node initial_load_general.js --input=jira-tickets.json");
    process.exit(1);
}

const inputFile = args.input;
console.log("Reading:", inputFile);

// ---------------------------
// Read + parse JSON
// ---------------------------
const issues = JSON.parse(
    fs.readFileSync(inputFile, "utf8")
);

loadFactTableV2(issues)
    .then(() => {
        console.log(`Fact table loaded! (Rows: ${issues.length})`);
        process.exit(0);
    })
    .catch((err) => {
        console.error(err);
        process.exit(1);
    });