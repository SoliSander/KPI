const JIRA_URL = 'https://jira.sm-ms.lan';
const PAT = 'fillInHere';


async function getStatusNames() {
    process.env.NODE_TLS_REJECT_UNAUTHORIZED = '0';
    const response = await fetch(`${JIRA_URL}/rest/api/2/status`, {
        headers: {
            Authorization: `Bearer ${PAT}`,
            Accept: 'application/json'
        }
    });

    const statuses = await response.json();

    return [...new Set(statuses.map(s => s.name))];
}

getStatusNames()
    .then(console.log)
    .catch(console.error);