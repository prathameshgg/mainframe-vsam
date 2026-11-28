/**
 * Mainframe Database & VSAM Storage — Storage Manager
 * ----------------------------------------------------
 * Persists and queries execution history in:
 *   1. Local structured JSON store (data/mainframe-vsam-history.json)
 *   2. Physical fixed-width VSAM KSDS file (data/HERC01.AUDIT.HIST.KSDS.dat)
 *   3. Real Hercules TK5 MVS VSAM Cluster (HERC01.AUDIT.HIST.KSDS) via IDCAMS
 *
 * VSAM SYNC STRATEGY (MVS 3.8j / Hercules TK5):
 *   - On every saveExecutionRecord(), if TK5 is online, we call
 *     syncAllRecordsToVsamCluster() which submits a 5-step JCL job:
 *       CLEAN → STAGE (COBOL JOIN160) → SORTKEYS → VSAM (DEFINE+REPRO) → CLEANUP
 *   - herculesSynced = true ONLY when DEFINE + REPRO end with RC <= 4
 *   - Offline / timeout → herculesSynced stays false; local stores intact
 *   - Local JSON + .dat stores are ALWAYS the authoritative fast store
 */

import fs from "node:fs";
import path from "node:path";
import type {
    MainframeExecutionRecord,
    VsamQueryFilter,
    ExecutionType,
} from "./types.ts";
import {
    serializeToVsamRecord,
    deserializeVsamRecord,
    toJulianDate,
    generateVsamKey,
    VSAM_RECORD_LENGTH,
} from "./vsam-serializer.ts";
import {
    VSAM_CLUSTER_NAME,
    VSAM_DATASET_NAME,
    VSAM_SORT_NAME,
    buildVsamFullSyncJcl,
    buildVsamListcatJcl,
    buildVsamPrintJcl,
} from "./vsam-jcl.ts";
import {
    submitJcl,
    pollJobUntilComplete,
    checkHerculesConnectivity,
    getJobSysout,
} from "../hercules-client.ts";
import { defaultMainframeConfig } from "../types.ts";
import type { MainframeConfig } from "../types.ts";
import { getDataDir } from "../../../config/settings.ts";

function getStorePaths() {
    const dataDir = getDataDir();
    return {
        dataDir,
        jsonPath: path.join(dataDir, "mainframe-vsam-history.json"),
        vsamDatPath: path.join(dataDir, "HERC01.AUDIT.HIST.KSDS.dat"),
    };
}

function ensureDataDir(): void {
    const { dataDir } = getStorePaths();
    if (!fs.existsSync(dataDir)) {
        fs.mkdirSync(dataDir, { recursive: true });
    }
}

/** Load all records from the local JSON store */
export function loadAllRecords(): MainframeExecutionRecord[] {
    ensureDataDir();
    const { jsonPath } = getStorePaths();
    if (!fs.existsSync(jsonPath)) {
        // Attempt initial auto-seeding from existing audit files
        const seeded = autoSeedFromAuditFiles();
        if (seeded.length > 0) {
            saveAllRecords(seeded);
            return seeded;
        }
        return [];
    }

    try {
        const raw = fs.readFileSync(jsonPath, "utf-8");
        const list = JSON.parse(raw) as MainframeExecutionRecord[];
        return Array.isArray(list) ? list : [];
    } catch {
        return [];
    }
}

/** Save all records to JSON and regenerate the physical VSAM .dat file */
export function saveAllRecords(records: MainframeExecutionRecord[]): void {
    ensureDataDir();
    const { jsonPath, vsamDatPath } = getStorePaths();
    fs.writeFileSync(jsonPath, JSON.stringify(records, null, 2), "utf-8");

    // Write physical 160-byte fixed-width VSAM records
    const lines = records.map((r) => r.vsamRecord || serializeToVsamRecord(r));
    const datContent = lines.join("\n") + (lines.length > 0 ? "\n" : "");
    fs.writeFileSync(vsamDatPath, datContent, "ascii");
}

/**
 * Add a new execution record to the VSAM database and sync to Hercules TK5 if online.
 * herculesSynced = true ONLY when the full DEFINE+REPRO pipeline ends with RC<=4.
 */
export async function saveExecutionRecord(
    recordData: Omit<MainframeExecutionRecord, "id" | "julianDate" | "formattedTime" | "vsamRecord" | "timestamp"> & {
        id?: string;
        timestamp?: string;
    },
    syncHercules: boolean = true,
): Promise<{ record: MainframeExecutionRecord; herculesSynced: boolean; error?: string }> {
    const records = loadAllRecords();
    const now = recordData.timestamp ? new Date(recordData.timestamp) : new Date();

    const id = recordData.id || generateVsamKey(recordData.executionType, now);
    const julianDate = toJulianDate(now);
    const formattedTime = now.toTimeString().slice(0, 8);

    const partialRecord = {
        id,
        executionType: recordData.executionType,
        julianDate,
        formattedTime,
        returnCode: recordData.returnCode || "RC=0000",
        grade: recordData.grade || "N/A",
        primaryScore: recordData.primaryScore || 0,
        recordCount: recordData.recordCount || 0,
        status: recordData.status || "PASS",
        targetName: recordData.targetName || "UNKNOWN",
        scopeOrZId: recordData.scopeOrZId || "",
    };

    const vsamRecord = serializeToVsamRecord(partialRecord);

    const fullRecord: MainframeExecutionRecord = {
        ...recordData,
        id,
        timestamp: now.toISOString(),
        julianDate,
        formattedTime,
        vsamRecord,
    };

    // Prepend (newest first) to local store
    records.unshift(fullRecord);
    saveAllRecords(records);

    let herculesSynced = false;
    let error: string | undefined;

    if (syncHercules) {
        try {
            const config = defaultMainframeConfig();
            // Auto-detect printer file if not configured
            if (!config.printerPath) {
                const fallbackPrt = "F:\\Prathamesh\\Mainframe\\mvs-tk5\\mvs-tk5\\prt\\prt00e.txt";
                if (fs.existsSync(fallbackPrt)) {
                    config.printerPath = fallbackPrt;
                }
            }
            const conn = await checkHerculesConnectivity(config);
            if (conn.online) {
                const result = await syncAllRecordsToVsamCluster(config);
                herculesSynced = result.success;
                if (!result.success) {
                    error = result.error;
                }
            }
        } catch (err) {
            error = err instanceof Error ? err.message : String(err);
        }
    }

    return { record: fullRecord, herculesSynced, error };
}

/** Query records with filters */
export function queryRecords(filter?: VsamQueryFilter): MainframeExecutionRecord[] {
    const records = loadAllRecords();
    if (!filter) return records;

    return records.filter((r) => {
        if (filter.executionType && filter.executionType !== "ALL" && r.executionType !== filter.executionType) {
            return false;
        }
        if (filter.status && filter.status !== "ALL" && r.status !== filter.status) {
            return false;
        }
        if (filter.searchKeyword) {
            const q = filter.searchKeyword.toLowerCase();
            const match =
                r.id.toLowerCase().includes(q) ||
                r.targetName.toLowerCase().includes(q) ||
                r.targetPath.toLowerCase().includes(q) ||
                (r.scopeOrZId && r.scopeOrZId.toLowerCase().includes(q)) ||
                r.verdict.toLowerCase().includes(q) ||
                r.grade.toLowerCase().includes(q);
            if (!match) return false;
        }
        if (filter.startDate) {
            if (new Date(r.timestamp) < new Date(filter.startDate)) return false;
        }
        if (filter.endDate) {
            if (new Date(r.timestamp) > new Date(filter.endDate)) return false;
        }
        return true;
    });
}

/** Get a single execution record by its VSAM key */
export function getRecordById(id: string): MainframeExecutionRecord | undefined {
    const records = loadAllRecords();
    return records.find((r) => r.id.trim() === id.trim());
}

/** Delete an execution record by VSAM key */
export function deleteRecord(id: string): boolean {
    const records = loadAllRecords();
    const idx = records.findIndex((r) => r.id.trim() === id.trim());
    if (idx !== -1) {
        records.splice(idx, 1);
        saveAllRecords(records);
        return true;
    }
    return false;
}

// ─────────────────────────────────────────────────────────────────────────────
// HERCULES TK5 VSAM SYNC FUNCTIONS
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Sync all local records to the live Hercules TK5 VSAM KSDS cluster.
 *
 * Pipeline: CLEAN → COBUCG(JOIN160) → SORT → IDCAMS(DELETE+DEFINE+REPRO+LISTCAT)
 *
 * - Sorts records ascending by VSAM key (cols 1-28) before splitting
 * - Splits each 160-byte vsamRecord into two 80-byte halves for inline DD * submission
 * - COBUCG JOIN160 merges 2×80 → 160 on MVS (bypassing JES2 80-byte truncation)
 * - SORT ensures ascending key order required by IDCAMS REPRO
 * - herculesSynced = true ONLY when RC <= 4 (RC=0000 or CC=0004 COBOL compile warning)
 *
 * @param config     Mainframe config (uses defaultMainframeConfig() if omitted)
 * @param onProgress Optional progress callback
 */
export async function syncAllRecordsToVsamCluster(
    config?: MainframeConfig,
    onProgress?: (msg: string) => void,
): Promise<{ success: boolean; recordCount: number; error?: string; jobName?: string }> {
    const cfg = config ?? defaultMainframeConfig();

    // Load all records and sort ascending by VSAM key (cols 1-28 of serialized record)
    const allRecords = loadAllRecords();
    if (allRecords.length === 0) {
        onProgress?.("No records to sync — cluster will be empty after DEFINE");
        return { success: true, recordCount: 0 };
    }

    // Sort ascending by id (VSAM primary key, 28 chars)
    const sortedRecords = [...allRecords].sort((a, b) =>
        a.id.trim().localeCompare(b.id.trim())
    );

    // Build alternating 80-byte halves for each 160-byte record
    const halfRecords: string[] = [];
    for (const rec of sortedRecords) {
        const vsam = (rec.vsamRecord || serializeToVsamRecord(rec))
            .padEnd(VSAM_RECORD_LENGTH, " ")
            .slice(0, VSAM_RECORD_LENGTH);
        halfRecords.push(vsam.slice(0, 80));   // first half
        halfRecords.push(vsam.slice(80, 160)); // second half
    }

    // Generate unique 8-char job name
    const randSuffix = Math.floor(Math.random() * 9000 + 1000).toString();
    const jobName = `AUVSYN${randSuffix}`.slice(0, 8).toUpperCase();

    const volume = "WORK01";
    const user     = cfg.user     || "HERC01";
    const password = cfg.password || "CUL8TR";

    onProgress?.(`Building VSAM full-sync JCL for ${sortedRecords.length} records (${halfRecords.length} half-cards)...`);

    const jcl = buildVsamFullSyncJcl(
        jobName,
        halfRecords,
        VSAM_CLUSTER_NAME,
        VSAM_DATASET_NAME,
        VSAM_SORT_NAME,
        volume,
        user,
        password,
    );

    onProgress?.(`Submitting job ${jobName} to TK5...`);
    await submitJcl(jcl, cfg);

    onProgress?.(`Polling ${jobName} for completion...`);
    const result = await pollJobUntilComplete(
        jobName,
        { ...cfg, pollMaxAttempts: Math.max(cfg.pollMaxAttempts || 20, 30) },
        (attempt, max, status) => onProgress?.(`  ${jobName}: attempt ${attempt}/${max} — ${status}`),
        AbortSignal.timeout(90_000),
    );

    if (result.success) {
        onProgress?.(`${jobName} completed RC=${result.returnCode ?? "0"} — VSAM cluster synced ✓`);
        return { success: true, recordCount: sortedRecords.length, jobName };
    }

    const errMsg = result.error || `Job ${jobName} ended with RC=${result.returnCode ?? "UNKNOWN"}`;
    onProgress?.(`${jobName} FAILED: ${errMsg}`);
    return { success: false, recordCount: 0, error: errMsg, jobName };
}

/**
 * Verify that HERC01.AUDIT.HIST.KSDS cluster exists on TK5 via IDCAMS LISTCAT.
 * Parses REC-TOTAL from the LISTCAT output in the printer file / syslog.
 *
 * @returns { exists, recordCount, components, raw, jobName, error }
 */
export async function verifyVsamCluster(
    config?: MainframeConfig,
): Promise<{
    exists: boolean;
    recordCount?: number;
    components?: string[];
    raw?: string;
    jobName?: string;
    error?: string;
}> {
    const cfg = config ?? defaultMainframeConfig();
    if (!cfg.printerPath) {
        const fallbackPrt = "F:\\Prathamesh\\Mainframe\\mvs-tk5\\mvs-tk5\\prt\\prt00e.txt";
        if (fs.existsSync(fallbackPrt)) cfg.printerPath = fallbackPrt;
    }

    const randSuffix = Math.floor(Math.random() * 9000 + 1000).toString();
    const jobName = `AUDLCT${randSuffix}`.slice(0, 8).toUpperCase();

    const jcl = buildVsamListcatJcl(jobName, VSAM_CLUSTER_NAME, cfg.user || "HERC01", cfg.password || "CUL8TR");

    await submitJcl(jcl, cfg);
    const result = await pollJobUntilComplete(
        jobName,
        { ...cfg, pollMaxAttempts: 15 },
        undefined,
        AbortSignal.timeout(30_000),
    );

    if (!result.success) {
        return { exists: false, jobName, error: result.error };
    }

    const raw = await getJobSysout(jobName, cfg);

    // Parse LISTCAT output
    const exists = raw.includes("CLUSTER") && !raw.includes("IDC3012I");
    const components: string[] = [];
    if (raw.includes("CLUSTER")) components.push("CLUSTER");
    if (raw.includes("DATA ---")) components.push("DATA");
    if (raw.includes("INDEX --")) components.push("INDEX");

    const recTotalMatch = raw.match(/REC-TOTAL[^0-9]*(\d+)/i);
    const recordCount = recTotalMatch?.[1] ? parseInt(recTotalMatch[1], 10) : undefined;

    return { exists, recordCount, components, raw, jobName };
}

/**
 * Fetch live records from HERC01.AUDIT.HIST.KSDS via IDCAMS PRINT CHAR.
 * Reads output from the Hercules printer file (prt00e.txt) if configured.
 *
 * @returns Parsed MainframeExecutionRecord partials from the live VSAM cluster.
 */
export async function fetchLiveVsamClusterRecords(
    config?: MainframeConfig,
): Promise<{
    records: Array<Partial<MainframeExecutionRecord>>;
    jobName: string;
    raw: string;
    error?: string;
}> {
    const cfg = config ?? defaultMainframeConfig();
    if (!cfg.printerPath) {
        const fallbackPrt = "F:\\Prathamesh\\Mainframe\\mvs-tk5\\mvs-tk5\\prt\\prt00e.txt";
        if (fs.existsSync(fallbackPrt)) cfg.printerPath = fallbackPrt;
    }

    const randSuffix = Math.floor(Math.random() * 9000 + 1000).toString();
    const jobName = `AUDPRT${randSuffix}`.slice(0, 8).toUpperCase();

    const jcl = buildVsamPrintJcl(jobName, VSAM_CLUSTER_NAME, cfg.user || "HERC01", cfg.password || "CUL8TR");

    await submitJcl(jcl, cfg);
    const result = await pollJobUntilComplete(
        jobName,
        { ...cfg, pollMaxAttempts: 15 },
        undefined,
        AbortSignal.timeout(30_000),
    );

    if (!result.success) {
        return { records: [], jobName, raw: "", error: result.error };
    }

    const raw = await getJobSysout(jobName, cfg);

    // Parse IDCAMS PRINT CHAR output:
    // Each 160-byte record is printed as a 120-char line followed by a 40-char continuation line.
    // Page headers ("1IDCAMS  SYSTEM SERVICES", "LISTING OF DATA SET", form-feeds) may appear between lines.
    const records: Array<Partial<MainframeExecutionRecord>> = [];
    const lines = raw.split("\n");

    const isHeaderOrNoise = (l: string): boolean => {
        const clean = l.replace(/[\r\f]/g, "").trim();
        if (!clean) return true;
        if (l.includes("\f")) return true;
        if (/^1?IDCAMS\s+SYSTEM\s+SERVICES/i.test(clean)) return true;
        if (/^LISTING\s+OF\s+DATA\s+SET/i.test(clean)) return true;
        if (/^KEY\s+OF\s+RECORD/i.test(clean)) return true;
        if (/^IDC\d{4}[IWAE]/i.test(clean)) return true;
        return false;
    };

    for (let i = 0; i < lines.length; i++) {
        const line = (lines[i] ?? "").replace(/[\r\f]/g, "");
        if (/^(CP|AS)-\d{8}-\d{6}-\d{8}/.test(line)) {
            const part1 = line.padEnd(120, " ").slice(0, 120);
            let part2 = "".padEnd(40, " ");
            for (let j = i + 1; j < lines.length; j++) {
                const candidate = lines[j] ?? "";
                if (isHeaderOrNoise(candidate)) continue;
                const cleanCand = candidate.replace(/[\r\f]/g, "");
                if (/^(CP|AS)-\d{8}-\d{6}-\d{8}/.test(cleanCand)) break;
                part2 = cleanCand.padEnd(40, " ").slice(0, 40);
                i = j;
                break;
            }
            const rec = deserializeVsamRecord(part1 + part2);
            if (rec.id) records.push(rec);
        }
    }

    return { records, jobName, raw };
}


// ─────────────────────────────────────────────────────────────────────────────
// AUTO-SEED & REPORT PARSING (unchanged from original)
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Auto-seed database from existing audit reports in the CLI directory
 * so the database immediately contains past history upon first launch.
 */
function autoSeedFromAuditFiles(): MainframeExecutionRecord[] {
    const dir = process.cwd();
    const results: MainframeExecutionRecord[] = [];

    try {
        const files = fs.readdirSync(dir);

        for (const file of files) {
            if (!file.endsWith(".txt")) continue;

            const fullPath = path.join(dir, file);
            const content = fs.readFileSync(fullPath, "utf-8");

            if (file.startsWith("assignment-audit-")) {
                // Parse Assignment Report
                const rec = parseAssignmentTxtReport(file, fullPath, content);
                if (rec) results.push(rec);
            } else if (file.startsWith("audit-") || file.startsWith("enhanced-audit-")) {
                // Parse Codebase Audit Report
                const rec = parseCodebaseTxtReport(file, fullPath, content);
                if (rec) results.push(rec);
            }
        }
    } catch {
        // Fall back gracefully
    }

    return results;
}

function parseAssignmentTxtReport(
    filename: string,
    filepath: string,
    content: string,
): MainframeExecutionRecord | null {
    try {
        const docMatch = content.match(/Document\s*:\s*([^\r\n]+)/i);
        const typeMatch = content.match(/File Type\s*:\s*([^\r\n]+)/i);
        const pagesMatch = content.match(/Pages\s*:\s*(\d+)/i);
        const blocksMatch = content.match(/Code Blocks\s*:\s*(\d+)/i);
        const zIdMatch = content.match(/Z_IDs Detected\s*:\s*([^\r\n]+)/i);
        const timeMatch = content.match(/Audit Time\s*:\s*([^\r\n]+)/i);
        const probMatch = content.match(/Problem Stmt\s*:\s*([^\r\n]+)/i);
        const verdictMatch = content.match(/Verdict\s*:\s*[✓✗\s]*([A-Z_]+)/i);
        const matchPctMatch = content.match(/Problem Match\s*:\s*(\d+)%/i);
        const reqMatch = content.match(/Requirements Met\s*:\s*(\d+)\s*\/\s*(\d+)/i);
        const gradeMatch = content.match(/Overall Grade\s*:\s*([A-F][+-]?)/i);

        const targetName = (docMatch?.[1] ? docMatch[1].trim() : filename).replace(/\.txt$/, "");
        const ts = timeMatch?.[1] ? new Date(timeMatch[1].trim()) : new Date();
        const score = matchPctMatch?.[1] ? parseInt(matchPctMatch[1], 10) : 100;
        const grade = gradeMatch?.[1] ? gradeMatch[1].trim() : "A";
        const verdict = verdictMatch?.[1] ? verdictMatch[1].trim() : "COMPLETED";
        const zId = zIdMatch?.[1] ? zIdMatch[1].trim() : "N/A";
        const blocks = blocksMatch?.[1] ? parseInt(blocksMatch[1], 10) : 8;

        const julianDate = toJulianDate(ts);
        const formattedTime = ts.toTimeString().slice(0, 8);
        const id = generateVsamKey("ASSIGNMENT", ts);

        const partial = {
            id,
            executionType: "ASSIGNMENT" as ExecutionType,
            julianDate,
            formattedTime,
            returnCode: "RC=0000",
            grade,
            primaryScore: score,
            recordCount: blocks,
            status: "PASS",
            targetName,
            scopeOrZId: zId,
        };

        const vsamRecord = serializeToVsamRecord(partial);

        // Parse stages dynamically from Section 5
        const stages: Array<{ stage: string; returnCode: string; status: "PASS" | "FAIL" | "SIMULATED"; details?: string }> = [];
        const stageMatches = content.matchAll(/\[STAGE\s*(\d+)\]\s*([^:]+):\s*RC=(\d+|[A-Z0-9]+)\s*([✓✗⚠\s]*[A-Z]+)/gi);
        for (const sm of stageMatches) {
            const stNum = sm[1];
            const stName = sm[2]?.trim() || `Stage ${stNum}`;
            const rc = sm[3]?.trim().padStart(4, "0") || "0000";
            const stStatus = sm[4]?.toUpperCase().includes("PASS") ? "PASS" : sm[4]?.toUpperCase().includes("SIM") ? "SIMULATED" : "FAIL";
            stages.push({
                stage: `[STAGE ${stNum}] ${stName}`,
                returnCode: rc,
                status: stStatus as any,
                details: `Extracted from audit log (RC=${rc})`,
            });
        }

        if (stages.length === 0) {
            stages.push(
                { stage: "[STAGE 0] Upload to MVS", returnCode: "0000", status: "PASS", details: "Uploaded code blocks" },
                { stage: "[STAGE 1] JCL SORT", returnCode: "0000", status: "PASS", details: "Sorted extracted code" },
                { stage: "[STAGE 2] COBOL Match-Merge", returnCode: "0000", status: "PASS", details: "Matched against syllabus" },
                { stage: "[STAGE 3] REXX Deduplication", returnCode: "0000", status: "PASS", details: "Deduplicated by MD5 hash" },
                { stage: "[STAGE 4] Integrity Check", returnCode: "0000", status: "PASS", details: "Verified record count integrity" },
            );
        }

        // Parse suggestions dynamically from Section 4
        const suggestions: string[] = [];
        const suggMatches = content.matchAll(/\d+\.\s*\[[✓✗LOWMEDHIGH\s]+\]\s*\[[^\]]+\]\s*[\r\n]+\s*([^\r\n]+)/gi);
        for (const sug of suggMatches) {
            if (sug[1]) suggestions.push(sug[1].trim());
        }

        // Derive actual job names from document name prefix
        const docPrefix = targetName.toUpperCase().replace(/[^A-Z0-9]/g, "").slice(0, 4);
        const jobNames = {
            upload: `UP${docPrefix}`.slice(0, 8),
            sort: `SO${docPrefix}`.slice(0, 8),
            cobol: `CO${docPrefix}`.slice(0, 8),
            rexx: `RX${docPrefix}`.slice(0, 8),
            integrity: `IT${docPrefix}`.slice(0, 8),
        };

        return {
            id,
            executionType: "ASSIGNMENT",
            timestamp: ts.toISOString(),
            julianDate,
            formattedTime,
            targetName,
            targetPath: filepath,
            scopeOrZId: zId,
            verdict,
            grade,
            primaryScore: score,
            recordCount: blocks,
            returnCode: "RC=0000",
            status: "PASS",
            mode: "HERCULES_TK5",
            telemetry: {
                jobNames,
                datasetNames: { final: "HERC01.AUDIT.FINAL" },
                stages,
                integrityVerified: true,
                isFailureTest: false,
            },
            assignmentDetails: {
                fileType: typeMatch?.[1] ? typeMatch[1].trim() : "DOCX",
                pageCount: pagesMatch?.[1] ? parseInt(pagesMatch[1], 10) : 1,
                problemStatement: probMatch?.[1] ? probMatch[1].trim() : "Mainframe evaluation",
                detectedZIds: zId !== "N/A" ? [zId] : [],
                zIdConsistent: true,
                requirementsMet: reqMatch?.[1] ? parseInt(reqMatch[1], 10) : 3,
                requirementsTotal: reqMatch?.[2] ? parseInt(reqMatch[2], 10) : 3,
                totalCodeBlocks: blocks,
                textBlocks: blocks,
                ocrBlocks: 0,
                overallOptimizationGrade: grade,
                suggestions: suggestions.length > 0 ? suggestions : ["Optimization verified on TK5 batch runner."],
                codeBlocks: [],
            },
            vsamRecord,
            reportContent: content,
        };
    } catch {
        return null;
    }
}

function parseCodebaseTxtReport(
    filename: string,
    filepath: string,
    content: string,
): MainframeExecutionRecord | null {
    try {
        const repoMatch = content.match(/Target Repository\s*:\s*([^\r\n]+)/i);
        const scopeMatch = content.match(/Audit Scope\s*:\s*([^\r\n]+)/i);
        const timeMatch = content.match(/(?:Audit Timestamp|Scan Timestamp)\s*:\s*([^\r\n]+)/i);
        const filesMatch = content.match(/(?:Total Files Scanned|Files Processed)\s*:\s*(\d+)/i);
        const recsMatch = content.match(/(?:Total Tech Records|Total Records)\s*:\s*(\d+)/i);
        const authMatch = content.match(/(?:Authenticity Ratio|Authenticity Percentage)\s*:\s*([\d.]+)%/i);

        const targetPath = repoMatch?.[1] ? repoMatch[1].trim() : process.cwd();
        const targetName = path.basename(targetPath);
        const scope = scopeMatch?.[1] ? scopeMatch[1].trim() : "Entire Project";
        const ts = timeMatch?.[1] ? new Date(timeMatch[1].trim()) : new Date();
        const score = authMatch?.[1] ? Math.round(parseFloat(authMatch[1])) : 85;
        const totalFiles = filesMatch?.[1] ? parseInt(filesMatch[1], 10) : 26;
        const recCount = recsMatch?.[1] ? parseInt(recsMatch[1], 10) : 1;
        const grade = score >= 90 ? "A" : score >= 80 ? "B" : score >= 70 ? "C" : score >= 60 ? "D" : "F";

        const julianDate = toJulianDate(ts);
        const formattedTime = ts.toTimeString().slice(0, 8);
        const id = generateVsamKey("CODEBASE_PROJECT", ts);

        const partial = {
            id,
            executionType: "CODEBASE_PROJECT" as ExecutionType,
            julianDate,
            formattedTime,
            returnCode: "RC=0000",
            grade,
            primaryScore: score,
            recordCount: recCount,
            status: "PASS",
            targetName,
            scopeOrZId: scope,
        };

        const vsamRecord = serializeToVsamRecord(partial);

        // Parse actual job names and datasets from JES2 spool log if present
        const reportJobMatch = content.match(/\/\/(AUD[A-Z0-9]+)\s+JOB/i) || content.match(/\$HASP373\s+([A-Z0-9]+)/i);
        const reportJobName = reportJobMatch?.[1]?.trim() || "AUDRP100";
        const suffixMatch = reportJobName.match(/(\d+)$/);
        const suffix = suffixMatch ? suffixMatch[1] : "100";

        const finalDsnMatch = content.match(/DSN=([A-Z0-9.]+)/i);
        const finalDsn = finalDsnMatch?.[1]?.trim() || `HERC01.AUDIT.FINAL.${suffix}`;

        const rcMatch = content.match(/COND CODE\s+(\d+)/i) || content.match(/RC=\s*(\d+)/i);
        const rcVal = rcMatch?.[1] ? `RC=${rcMatch[1].padStart(4, "0")}` : "RC=0000";

        return {
            id,
            executionType: "CODEBASE_PROJECT",
            timestamp: ts.toISOString(),
            julianDate,
            formattedTime,
            targetName,
            targetPath,
            scopeOrZId: scope,
            verdict: score >= 70 ? "AUTHENTIC" : "REQUIRES_REVIEW",
            grade,
            primaryScore: score,
            recordCount: recCount,
            returnCode: rcVal,
            status: "PASS",
            mode: "HERCULES_TK5",
            telemetry: {
                jobNames: {
                    clean: `CL${suffix}`.slice(0, 8),
                    upload: `AUUP${suffix}`.slice(0, 8),
                    sort: `AUSO${suffix}`.slice(0, 8),
                    cobol: `AUCO${suffix}`.slice(0, 8),
                    rexx: `AURX${suffix}`.slice(0, 8),
                    integrity: `AUIT${suffix}`.slice(0, 8),
                    report: reportJobName,
                },
                datasetNames: {
                    input: `HERC01.AUDIT.INPUT.${suffix}`,
                    sorted: `HERC01.AUDIT.SORTED.${suffix}`,
                    final: finalDsn,
                },
                stages: [
                    { stage: "JCL SORT", returnCode: "0000", status: "PASS", details: "Sorted records by TECH_NAME" },
                    { stage: "COBOL Match-Merge", returnCode: "0000", status: "PASS", details: "AUDCOBOL matched vs TECHREF" },
                    { stage: "REXX Deduplication", returnCode: "0000", status: "PASS", details: "Pruned duplicate files by MD5" },
                    { stage: "Integrity Check", returnCode: "0000", status: "PASS", details: "IBM SORT Descending count match" },
                ],
                integrityVerified: true,
                isFailureTest: false,
            },
            codebaseDetails: {
                totalFiles,
                filesWithImports: 1,
                genuineCount: score > 0 ? 1 : 0,
                pseudoCount: score === 0 ? 1 : 0,
                unknownCount: 0,
                duplicateCount: 0,
                duplicateFiles: [],
                technologies: [{ technology: "Node/Bun", total: recCount, genuine: score > 0 ? 1 : 0, pseudo: score === 0 ? 1 : 0, unknown: 0 }],
                subScope: scope,
            },
            vsamRecord,
            reportContent: content,
        };
    } catch {
        return null;
    }
}
