const pool = require('./db');
const { getDimensionId } = require('./dimensions');

function normalizeNumber(value) {
    if (value === undefined || value === null) return null;

    const v = String(value).trim();
    if(v === '') return null;

    const n = Number(v);
    return Number.isNaN(n) ? null : n;
}

function parseDateTime(value) {
    if (!value) {
        return { date: null, time: null };
    }

    const [datePart, timePart] = value.split(" ");
    const [day, month, year] = datePart.split("/");
    const [hour, minute] = timePart.split(":");

    return {
        date: `${year}-${month}-${day}`,
        time: `${hour}:${minute}:00`
    };
}

function parseDateTimeV2(value) {
    if (!value) {
        return {
            date: null,
            time: null
        };
    }

    const d = new Date(value);

    if (isNaN(d.getTime())) {
        return {
            date: null,
            time: null
        };
    }

    return {
        date: d.toISOString().substring(0, 10),
        time: d.toTimeString().substring(0, 8)
    };
}

async function loadFactTable(rows) {
    const client = await pool.connect();
    let [datePart, timePart] = [];
    let [day, month, year] = [];
    let [hour, minute] = [];

    try {
        await client.query("BEGIN");

        for(const row of rows) {

            const issueKey = row[0];
            const issueId = row[1];
            const status = row[3];
            const created = row[4];
            const updated = row[5];
            const creator = row[6];
            const originalEstimate = row[7];
            const priority = row[8];
            const remainingEstimate = row[9];
            const timeSpent = row[10];
            const assignee = row[11];
            const epic = row[12];
            const project = row[0].split("-")[0];
            const summary = row[23];
            const tickettype = row[24];
            const resolved = row[28];

            const issueKeyId = await getDimensionId(client, 'dimissuekey', "issuekey", issueKey);
            const statusId = await getDimensionId(client, 'dimstatus', "status", status);
            const createdDT = parseDateTime(created);
            const updatedDT = parseDateTime(updated);
            const creatorId = await getDimensionId(client, 'dimcreator', "creator", creator);
            const calcOriginalEstimate = normalizeNumber(originalEstimate);
            const priorityId = await getDimensionId(client, 'dimpriority', "priority", priority);
            const calcRemainingEstimate = normalizeNumber(remainingEstimate);
            const calcTimeSpent = normalizeNumber(timeSpent);
            const assigneeId = await getDimensionId(client, 'dimassignee', "assignee", assignee);
            const epicId = await getDimensionId(client, 'dimepic', "epic_key", epic);
            const projectId = await getDimensionId(client, 'dimproject', "project", project);
            const typeId = await getDimensionId(client, 'dimtickettype', "ticket_type", tickettype);
            const resolvedDT = parseDateTime(resolved);

            await client.query(
                `
                INSERT INTO facttable(
	            issueid, createddate, createdtime, updateddate, updatedtime, originalestimate, remainingestimate, issuekey, status, creator, priority, assignee, timespent, epic, project, summary, ticket_type, resolveddate, resolvedtime)
	            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19);
                `,
                [issueId, createdDT.date, createdDT.time, updatedDT.date, updatedDT.time, calcOriginalEstimate, calcRemainingEstimate, issueKeyId, statusId, creatorId, priorityId, assigneeId, calcTimeSpent, epicId, projectId, summary, typeId, resolvedDT.date, resolvedDT.time]
            );
        }
        await client.query("COMMIT");
    } catch (err) {
        await client.query("ROLLBACK");
        console.log(err);
    } finally {
        client.release();
    }
}

async function loadFactTableV2(issues, progressCallback) {
    const client = await pool.connect();

    let processed = 0;

    try {
        await client.query("BEGIN");

        for (const issue of issues) {

            const issueKey = issue.key;
            const issueId = issue.id;
            const status = issue.fields.status?.name;
            const created = issue.fields.created;
            const updated = issue.fields.updated;

            const creator =
                issue.fields.creator?.displayName ||
                issue.fields.creator?.name;

            const originalEstimate =
                issue.fields.timeoriginalestimate;

            const priority =
                issue.fields.priority?.name;

            const remainingEstimate =
                issue.fields.timeestimate;

            const timeSpent =
                issue.fields.timespent;

            const assignee =
                issue.fields.assignee?.displayName ||
                issue.fields.assignee?.name;

            const epic =
                issue.fields.customfield_10100;

            const project =
                issue.fields.project?.key;

            const summary =
                issue.fields.summary;

            const tickettype =
                issue.fields.issuetype?.name;

            const resolved =
                issue.fields.resolutiondate;

            const issueKeyId = await getDimensionId(client, 'dimissuekey', 'issuekey', issueKey);
            const statusId = await getDimensionId(client, 'dimstatus', 'status', status);
            const creatorId = await getDimensionId(client, 'dimcreator', 'creator', creator);
            const priorityId = await getDimensionId(client, 'dimpriority', 'priority', priority);
            const assigneeId = await getDimensionId(client, 'dimassignee', 'assignee', assignee);
            const epicId = await getDimensionId(client, 'dimepic', 'epic_key', epic);
            const projectId = await getDimensionId(client, 'dimproject', 'project', project);
            const typeId = await getDimensionId(client, 'dimtickettype', 'ticket_type', tickettype);

            const createdDT = parseDateTimeV2(created);
            const updatedDT = parseDateTimeV2(updated);
            const resolvedDT = parseDateTimeV2(resolved);

            await client.query(
                `
                INSERT INTO facttable(
                    issueid,
                    createddate,
                    createdtime,
                    updateddate,
                    updatedtime,
                    originalestimate,
                    remainingestimate,
                    issuekey,
                    status,
                    creator,
                    priority,
                    assignee,
                    timespent,
                    epic,
                    project,
                    summary,
                    ticket_type,
                    resolveddate,
                    resolvedtime
                )
                VALUES (
                    $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,
                    $11,$12,$13,$14,$15,$16,$17,$18,$19
                )
                ON CONFLICT DO NOTHING;`,
                [
                    issueId,
                    createdDT.date,
                    createdDT.time,
                    updatedDT.date,
                    updatedDT.time,
                    normalizeNumber(originalEstimate),
                    normalizeNumber(remainingEstimate),
                    issueKeyId,
                    statusId,
                    creatorId,
                    priorityId,
                    assigneeId,
                    normalizeNumber(timeSpent),
                    epicId,
                    projectId,
                    summary,
                    typeId,
                    resolvedDT.date,
                    resolvedDT.time
                ]
            );
        }

        await client.query("COMMIT");
        processed++;

        progressCallback?.(processed, issues.length);
    } catch (err) {
        await client.query("ROLLBACK");
        console.error(err);
    } finally {
        client.release();
    }
}

module.exports = { loadFactTable, loadFactTableV2 }