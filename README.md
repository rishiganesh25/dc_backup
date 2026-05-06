# DCVault

DCVault is a version-control framework for **Salesforce Data Cloud**. It automatically backs up all your Data Cloud asset definitions into a Git repository, giving you a full audit trail of every change — who changed what, when, and exactly what was different.

**Why DCVault?**

Data Cloud has no built-in version history for asset definitions. If someone edits a segment filter, remaps a DLO field, or modifies a Calculated Insight SQL expression, that change is gone forever. DCVault solves this by syncing every asset into Git-tracked files with:

- Full JSON definitions and SQL expressions (segments, calculated insights, transforms, mappings)
- Human-readable changelogs with collapsible inline diffs
- Metadata manifests (status, type, modified dates, who made the change)
- Field-level DLO→DMO mapping rules — the highest-value thing to version-control
- Automatic daily syncs via GitHub Actions

---

## What Gets Backed Up

| Category | Description | Output Directory |
|---|---|---|
| **Segments** | Filter criteria, population, publish status | `dc-content/segments/` |
| **Calculated Insights** | SQL metric expressions | `dc-content/calculated-insights/` |
| **Data Transforms** | SQL transformation logic | `dc-content/data-transforms/` |
| **Data Streams** | Source connector configs and field configs | `dc-content/data-streams/` |
| **Identity Resolution** | Rulesets with rule priority and match config | `dc-content/identity-resolution/` |
| **Activation Targets** | Destination system configs | `dc-content/activation-targets/` |
| **Activations** | Segment-to-target mappings and schedules | `dc-content/activations/` |
| **Data Lake Objects** | Full DLO field schemas (name, type, nullable) | `dc-content/data-lake-objects/` |
| **Data Model Objects** | Full DMO field schemas + relationship edges | `dc-content/data-model-objects/` |
| **DLO→DMO Mappings** | Field-level mapping rules (source → target, transformation, filter) | `dc-content/mappings/` |

Each category also gets a `manifest.json` with metadata for every asset.

---

## Prerequisites

- **Python 3.10+**
- **Git**
- **A GitHub account** (or any Git hosting provider)
- **Salesforce Connected App** with Data Cloud API access (see setup below)

---

## Setup Guide

### Step 1: Create a Salesforce Connected App

1. Log in to your Salesforce org and navigate to **Setup > App Manager**
2. Click **New Connected App**
3. Under **API (Enable OAuth Settings)**:
   - Check **Enable OAuth Settings**
   - Set Callback URL to `https://localhost` (not used, but required)
   - Add these OAuth Scopes:
     - `Manage user data via APIs (api)`
     - `Access Data Cloud, Ingestion API, and related resources (cdp_ingest_api)`
     - `Access Data Cloud Query API resources (cdp_query_api)`
     - `Access Data Cloud Profile API resources (cdp_profile_api)`
     - `Perform requests at any time (refresh_token, offline_access)`
4. Enable **Client Credentials Flow**:
   - Go to **Manage Connected App > Edit Policies**
   - Under **Client Credentials Flow**, assign a Run As user with Data Cloud admin access
5. Save and note down the **Consumer Key** (Client ID) and **Consumer Secret** (Client Secret)

### Step 2: Fork this Repository

Fork this repo and make it **private** (it will contain your org's asset definitions).

### Step 3: Set Up Automated Daily Sync (GitHub Actions)

1. Go to **Settings > Secrets and variables > Actions** in your GitHub repo
2. Add these **repository secrets**:

   | Secret Name | Value |
   |---|---|
   | `SF_CLIENT_ID` | Your Connected App Consumer Key |
   | `SF_CLIENT_SECRET` | Your Connected App Consumer Secret |
   | `SF_LOGIN_URL` | `https://login.salesforce.com` (or `https://test.salesforce.com` for sandbox) |

3. Optionally, add this **repository variable** (not secret):

   | Variable Name | Value |
   |---|---|
   | `SF_API_VERSION` | `62.0` (or your preferred version) |

4. Go to the **Actions** tab and enable the workflow if prompted
5. Click **Run workflow** to trigger the first sync manually

From now on, the workflow will:
- Run `scripts/sync_dc_assets.py` daily at midnight UTC
- Commit any changes to `dc-content/` with a detailed commit message
- Skip the commit if nothing has changed

### Step 4: Running Locally

```bash
# Clone your fork
git clone https://github.com/your-org/dc_backup.git
cd dc_backup

# Install dependencies
pip install -r requirements.txt

# Set credentials
export SF_CLIENT_ID="your_client_id"
export SF_CLIENT_SECRET="your_client_secret"
export SF_LOGIN_URL="https://login.salesforce.com"

# Run
python scripts/sync_dc_assets.py
```

---

## Output Structure

After the first sync, your repository will look like this:

```
dc-content/
├── segments/
│   ├── abc123_Gold_Customers.json
│   ├── def456_Lapsed_Members.json
│   └── manifest.json
├── calculated-insights/
│   ├── TotalRevenueLast90Days.sql
│   ├── AvgOrderValue.sql
│   └── manifest.json
├── data-transforms/
│   ├── xyz789_Normalize_Email.sql
│   └── manifest.json
├── data-streams/
│   ├── stream001_Salesforce_CRM.json
│   ├── stream002_Commerce_Orders.json
│   └── manifest.json
├── identity-resolution/
│   ├── rs001_Fuzzy_Email_Name.json
│   └── manifest.json
├── activation-targets/
│   ├── tgt001_Marketing_Cloud.json
│   └── manifest.json
├── activations/
│   ├── act001_Gold_to_MC.json
│   └── manifest.json
├── data-lake-objects/
│   ├── ContactPointEmail__dlm.json
│   ├── SalesOrder__dlm.json
│   └── manifest.json
├── data-model-objects/
│   ├── Individual__dlm.json
│   ├── SalesOrder__dlm.json
│   └── manifest.json
├── mappings/
│   ├── ContactPointEmail__dlm_to_Individual__dlm.json
│   ├── SalesOrder__dlm_to_SalesOrder__dlm.json
│   └── manifest.json
├── CHANGELOG.md
└── .commit-summary
```

### File Formats

**Segments** (`.json`) — full definition with filter criteria surfaced at the top:
```json
{
  "id": "abc123",
  "name": "Gold Customers",
  "status": "Published",
  "filterExpression": "TotalRevenue >= 10000 AND Tier = 'Gold'",
  "populationName": "Individual",
  ...
}
```

**Calculated Insights** (`.sql`) — SQL expression with a metadata header:
```sql
-- Name: TotalRevenueLast90Days
-- Last Modified: 2026-04-15T10:00:00Z
-- Modified By: Jane Smith

SELECT
  ssot__Individual__dlm.ssot__Id__c AS IndividualId,
  SUM(ssot__SalesOrder__dlm.ssot__GrandTotalAmount__c) AS TotalRevenue
FROM ssot__Individual__dlm
JOIN ssot__SalesOrder__dlm ON ...
WHERE ssot__SalesOrder__dlm.ssot__OrderedDate__c >= LAST_N_DAYS:90
GROUP BY IndividualId
```

**DLO→DMO Mappings** (`.json`) — field-level mapping rules per object pair:
```json
{
  "sourceDloApiName": "ContactPointEmail__dlm",
  "targetDmoApiName": "Individual__dlm",
  "mappingSetName": "Contact_to_Individual",
  "fieldMappings": [
    {
      "sourceField": "EmailAddress__c",
      "targetField": "ssot__EmailAddress__c",
      "transformation": null,
      "filter": null
    },
    {
      "sourceField": "FirstName__c",
      "targetField": "ssot__FirstName__c",
      "transformation": "UPPER(FirstName__c)",
      "filter": null
    }
  ]
}
```

### Manifest Files

Each `manifest.json` contains metadata for every asset in that category:
```json
[
  {
    "file": "abc123_Gold_Customers.json",
    "id": "abc123",
    "name": "Gold Customers",
    "modifiedDate": "2026-04-15T10:00:00Z",
    "modifiedBy": "Jane Smith",
    "status": "Published",
    "type": "FilterBased"
  }
]
```

### CHANGELOG.md

A running history of every sync, showing what was added, modified, or deleted — with collapsible inline diffs for modified assets:

```markdown
## 2026-04-15T00:00:00Z

### Added (1)
- `segments/new999_Reactivation_Campaign.json` -- "Reactivation Campaign" (modified in Data Cloud by John on 2026-04-14)

### Modified (1)
- `mappings/ContactPointEmail__dlm_to_Individual__dlm.json` -- "Contact_to_Individual" (modified in Data Cloud by Jane on 2026-04-15)

<details>
<summary>Diff for mappings/ContactPointEmail__dlm_to_Individual__dlm.json</summary>

...inline diff...

</details>

### Unchanged: 62 asset(s)
```

---

## Reviewing Changes

### In GitHub UI

- **Commit history** — click the "commits" link on the repo page to see all syncs
- **File history** — open any file and click **History** to see every change to that specific asset
- **Blame view** — open any file and click **Blame** to trace each field back to a specific sync
- **CHANGELOG.md** — browse `dc-content/CHANGELOG.md` for a human-readable summary with inline diffs

### Via Git CLI

```bash
# View all sync commits
git log --oneline

# See what changed in a specific sync
git show <commit-hash>

# View full change history for one segment
git log -p -- dc-content/segments/abc123_Gold_Customers.json

# See all mapping changes ever
git log -p -- dc-content/mappings/

# Compare two points in time
git diff <old-hash> <new-hash> -- dc-content/
```

---

## Notes

1. **API Scope** — The script uses the Salesforce Connect REST API (`/services/data/v{version}/ssot/`) for most asset types and falls back to SOQL for Data Transforms and field mappings when the REST endpoint is unavailable. Both methods require the `cdp_query_api` scope.

2. **Data Transforms** — If the `DataTransformDefinition` SObject is not accessible via SOQL (e.g. due to org configuration), the script falls back to the `/ssot/data-transforms/` REST endpoint. Check the run log if transforms show 0 results.

3. **DLO→DMO Mappings** — The script tries the `/ssot/data-model/` REST endpoint first, then falls back to SOQL on `FieldMappingRow`. If both are unavailable in your org, mappings will be skipped with a warning. This is the most org-version-dependent feature.

4. **API Version** — Data Cloud Connect REST API endpoints evolve quickly. If you see 404 errors on specific endpoints, try bumping `SF_API_VERSION` to the latest available version. The default is `62.0`.

5. **First Run** — The first sync will show all assets as "added". Subsequent runs correctly detect added, modified, deleted, and unchanged assets.

6. **Multiple Orgs / Sandboxes** — Create separate forks (or branches) for each org. Set `SF_LOGIN_URL` to `https://test.salesforce.com` for sandboxes. Each org needs its own GitHub Secrets.

7. **Deleted Assets** — When an asset is deleted from Data Cloud, the script removes the corresponding file and records the deletion (including the last known content) in CHANGELOG.md. The deleted content remains in Git history permanently.

8. **Performance** — The script fetches each segment, stream, ruleset, and activation individually after the list call to get the full detail payload. For large orgs with hundreds of assets, this can take several minutes. The GitHub Actions timeout is set to 60 minutes.

9. **Credentials Security** — Never commit your credentials. Always use environment variables locally or GitHub Secrets for automated workflows. The Client Secret provides full Data Cloud API access.

---

## License

MIT
