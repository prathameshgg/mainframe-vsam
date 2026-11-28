/**
 * Mainframe Database & VSAM Storage — IDCAMS JCL Templates
 * ---------------------------------------------------------
 * Generates JCL jobs for creating, populating, and querying the
 * VSAM KSDS (Key-Sequenced Data Set) on Hercules TK5 via IDCAMS.
 *
 * KEY ARCHITECTURAL NOTES (MVS 3.8j / Hercules TK5):
 *   1. JES2 card-reader truncates ALL inline DD * data to 80 bytes.
 *      ⚠ NEVER feed 160-byte records directly into //SYSUT1 DD *.
 *      buildVsamReproJcl() is kept for API compat but IS DEPRECATED for
 *      live 160-byte records — use buildVsamFullSyncJcl() instead.
 *   2. DEFINE CLUSTER requires UNIQUE on WORK01 (non-SMS volume).
 *   3. SORT requires //SYSOUT DD SYSOUT=* (not SYSPRINT) on this TK5 build.
 *   4. SORTWK01/02 must use UNIT=SYSDA (not VOL=SER=WORK01) so SORT
 *      can allocate temporary space on any available 3390 volume.
 *   5. COBOL COBUCG compile always returns CC=0004 (harmless warning).
 *      Use COND=(8,LT) on subsequent steps — NOT COND=(0,NE).
 *   6. After IEFBR14 DELETE fails (NOT DELETED 8), use IDCAMS DELETE
 *      + SET MAXCC=0 in the CLEAN step so a stale catalog entry does
 *      not block the subsequent DISP=(,CATLG,DELETE) allocation.
 */

function makeJobCard(
    name: string,
    desc: string,
    user: string = "HERC01",
    password: string = "CUL8TR",
): string[] {
    const pwdPart = password ? `,PASSWORD=${password}` : "";
    const cleanName = name.trim().slice(0, 8).toUpperCase();
    return [
        `//${cleanName} JOB (ACCT),'${desc.slice(0, 20)}',`,
        `//         CLASS=A,MSGCLASS=A,USER=${user}${pwdPart}`,
    ];
}

export const VSAM_CLUSTER_NAME = "HERC01.AUDIT.HIST.KSDS";
export const VSAM_DATASET_NAME = "HERC01.AUDIT.HIST.DATA";
export const VSAM_SORT_NAME    = "HERC01.AUDIT.HIST.SORT";

/** COBOL JOIN160 source (proven to compile on CB545 V2 LVL78 / TK5).
 *  Reads pairs of 80-byte IN80 records and writes one 160-byte OUT160 record.
 *  CC=0004 is expected (IKF4072I-W warning) — not an error. */
const JOIN160_SOURCE = [
    "       IDENTIFICATION DIVISION.",
    "       PROGRAM-ID. JOIN160.",
    "       ENVIRONMENT DIVISION.",
    "       INPUT-OUTPUT SECTION.",
    "       FILE-CONTROL.",
    "           SELECT IN80  ASSIGN TO UT-S-IN80.",
    "           SELECT OUT160 ASSIGN TO UT-S-OUT160.",
    "       DATA DIVISION.",
    "       FILE SECTION.",
    "       FD  IN80",
    "           RECORDING MODE IS F",
    "           LABEL RECORDS ARE OMITTED",
    "           RECORD CONTAINS 80 CHARACTERS.",
    "       01  IN-REC              PIC X(80).",
    "       FD  OUT160",
    "           RECORDING MODE IS F",
    "           LABEL RECORDS ARE STANDARD",
    "           BLOCK CONTAINS 0 RECORDS",
    "           RECORD CONTAINS 160 CHARACTERS.",
    "       01  OUT-REC.",
    "           05 OUT-PART1        PIC X(80).",
    "           05 OUT-PART2        PIC X(80).",
    "       WORKING-STORAGE SECTION.",
    "       01  WS-EOF              PIC X VALUE 'N'.",
    "       PROCEDURE DIVISION.",
    "       MAIN-PARA.",
    "           OPEN INPUT IN80 OUTPUT OUT160.",
    "           PERFORM READ-LOOP UNTIL WS-EOF = 'Y'.",
    "           CLOSE IN80 OUT160.",
    "           STOP RUN.",
    "       READ-LOOP.",
    "           READ IN80 INTO OUT-PART1",
    "               AT END MOVE 'Y' TO WS-EOF.",
    "           IF WS-EOF = 'N'",
    "               PERFORM READ-SECOND.",
    "       READ-SECOND.",
    "           READ IN80 INTO OUT-PART2",
    "               AT END MOVE SPACES TO OUT-PART2.",
    "           WRITE OUT-REC.",
];

/**
 * Full 5-step JCL to sync all 160-byte VSAM records to Hercules TK5.
 *
 * Steps:
 *   CLEAN    — IDCAMS DELETE staging/sort datasets (clears stale catalog entries)
 *   STAGE    — COBUCG inline COBOL merges pairs of 80-byte half-records → 160-byte PS
 *   SORTKEYS — SORT by cols 1-28 (ascending VSAM key) for REPRO in-sequence requirement
 *   VSAM     — IDCAMS DELETE+DEFINE CLUSTER + REPRO + LISTCAT verify
 *   CLEANUP  — IDCAMS DELETE staging/sort datasets (runs only if VSAM failed)
 *
 * @param jobName      8-char MVS job name
 * @param halfRecords  Array of 80-byte strings, alternating first-80 / second-80 of each
 *                     160-byte record. Length MUST be even (2 entries per logical record).
 *                     Records should already be sorted ascending by key before splitting.
 * @param clusterName  VSAM KSDS cluster name (default HERC01.AUDIT.HIST.KSDS)
 * @param stagingName  Staging PS dataset name  (default HERC01.AUDIT.HIST.DATA)
 * @param sortName     Sort output PS dataset   (default HERC01.AUDIT.HIST.SORT)
 * @param volume       DASD volume serial       (default WORK01)
 * @param user         MVS user ID              (default HERC01)
 * @param password     MVS password             (default CUL8TR)
 */
export function buildVsamFullSyncJcl(
    jobName: string,
    halfRecords: string[],
    clusterName: string = VSAM_CLUSTER_NAME,
    stagingName: string = VSAM_DATASET_NAME,
    sortName: string    = VSAM_SORT_NAME,
    volume: string      = "WORK01",
    user: string        = "HERC01",
    password: string    = "CUL8TR",
): string {
    // Ensure every half-record is exactly 80 bytes (pad / truncate)
    const safeHalves = halfRecords.map((h) => h.padEnd(80, " ").slice(0, 80));

    return [
        ...makeJobCard(jobName, "VSAM-FULL-SYNC", user, password),

        // ── Step 1: CLEAN ──────────────────────────────────────────────────────
        `//CLEAN    EXEC PGM=IDCAMS`,
        `//SYSPRINT DD SYSOUT=*`,
        `//SYSIN    DD *`,
        `  DELETE ${stagingName} NONVSAM SCRATCH`,
        `  SET MAXCC = 0`,
        `  DELETE ${sortName} NONVSAM SCRATCH`,
        `  SET MAXCC = 0`,
        `/*`,

        // ── Step 2: STAGE (COBUCG inline COBOL JOIN160) ────────────────────────
        `//STAGE    EXEC COBUCG`,
        `//COB.SYSIN DD *`,
        ...JOIN160_SOURCE,
        `/*`,
        `//GO.IN80  DD *`,
        ...safeHalves,
        `/*`,
        `//GO.OUT160 DD DSN=${stagingName},`,
        `//            DISP=(,CATLG,DELETE),`,
        `//            UNIT=3390,VOL=SER=${volume},`,
        `//            SPACE=(TRK,(20,10),RLSE),`,
        `//            DCB=(RECFM=FB,LRECL=160,BLKSIZE=1600)`,

        // ── Step 3: SORTKEYS ───────────────────────────────────────────────────
        `//SORTKEYS EXEC PGM=SORT,COND=(8,LT)`,
        `//SORTLIB  DD DSN=SYS1.SORTLIB,DISP=SHR`,
        `//SYSOUT   DD SYSOUT=*`,          // SORT uses SYSOUT, not SYSPRINT
        `//SORTIN   DD DSN=${stagingName},DISP=SHR,`,
        `//            DCB=(RECFM=FB,LRECL=160,BLKSIZE=1600)`,
        `//SORTOUT  DD DSN=${sortName},`,
        `//            DISP=(,CATLG,DELETE),`,
        `//            UNIT=3390,VOL=SER=${volume},`,
        `//            SPACE=(TRK,(20,10),RLSE),`,
        `//            DCB=(RECFM=FB,LRECL=160,BLKSIZE=1600)`,
        `//SORTWK01 DD UNIT=3390,SPACE=(CYL,(1,1))`,
        `//SORTWK02 DD UNIT=3390,SPACE=(CYL,(1,1))`,
        `//SORTWK03 DD UNIT=3390,SPACE=(CYL,(1,1))`,
        `//SYSIN    DD *`,
        `  SORT FIELDS=(1,28,CH,A)`,
        `/*`,

        // ── Step 4: VSAM (DELETE + DEFINE + REPRO + LISTCAT) ──────────────────
        `//VSAM     EXEC PGM=IDCAMS,COND=(8,LT)`,
        `//SYSPRINT DD SYSOUT=*`,
        `//WORK01   DD UNIT=3390,VOL=SER=${volume},DISP=OLD`,
        `//SYSIN    DD *`,
        `  DELETE ${clusterName} CLUSTER PURGE`,
        `  SET MAXCC = 0`,
        `  DEFINE CLUSTER (NAME(${clusterName}) -`,
        `         INDEXED -`,
        `         KEYS(28 0) -`,
        `         RECORDSIZE(160 160) -`,
        `         VOLUMES(${volume}) -`,
        `         TRACKS(20 10) -`,
        `         UNIQUE -`,
        `         SHAREOPTIONS(2 3)) -`,
        `       DATA (NAME(${clusterName}.DATA)) -`,
        `       INDEX (NAME(${clusterName}.INDEX))`,
        `  REPRO INDATASET(${sortName}) -`,
        `        OUTDATASET(${clusterName})`,
        `  LISTCAT ENTRIES(${clusterName}) ALL`,
        `/*`,

        // ── Step 5: CLEANUP (only runs if VSAM failed: COND=(0,LT,VSAM)) ──────
        `//CLEANUP  EXEC PGM=IDCAMS,COND=(0,LT,VSAM)`,
        `//SYSPRINT DD SYSOUT=*`,
        `//SYSIN    DD *`,
        `  DELETE ${stagingName} NONVSAM SCRATCH`,
        `  SET MAXCC = 0`,
        `  DELETE ${sortName} NONVSAM SCRATCH`,
        `  SET MAXCC = 0`,
        `/*`,
        "",
    ].join("\n");
}

/**
 * JCL to run IDCAMS LISTCAT on the VSAM KSDS cluster.
 * Returns CLUSTER / DATA / INDEX component details and REC-TOTAL.
 */
export function buildVsamListcatJcl(
    jobName: string = "AUDLCAT1",
    clusterName: string = VSAM_CLUSTER_NAME,
    user: string = "HERC01",
    password: string = "CUL8TR",
): string {
    return [
        ...makeJobCard(jobName, "VSAM-LISTCAT", user, password),
        `//STEP01   EXEC PGM=IDCAMS`,
        `//SYSPRINT DD SYSOUT=*`,
        `//SYSIN    DD *`,
        `  LISTCAT ENTRIES(${clusterName}) ALL`,
        `/*`,
        "",
    ].join("\n");
}

/**
 * JCL to run IDCAMS PRINT CHAR on the VSAM KSDS cluster.
 * Output in printer file contains 160-byte records as human-readable CHAR dump.
 */
export function buildVsamPrintJcl(
    jobName: string = "AUDPRT1",
    clusterName: string = VSAM_CLUSTER_NAME,
    user: string = "HERC01",
    password: string = "CUL8TR",
): string {
    return [
        ...makeJobCard(jobName, "VSAM-PRINT-CHAR", user, password),
        `//STEP01   EXEC PGM=IDCAMS`,
        `//SYSPRINT DD SYSOUT=*`,
        `//SYSIN    DD *`,
        `  PRINT INDATASET(${clusterName}) CHAR`,
        `/*`,
        "",
    ].join("\n");
}

/**
 * JCL to define the VSAM KSDS Cluster using IDCAMS on volume WORK01.
 * Deletes any existing cluster with MAXCC=0 before allocation.
 *
 * NOTE: This standalone DEFINE does not load records. Use buildVsamFullSyncJcl()
 * to define + populate + verify in one atomic job.
 */
export function buildVsamDefineClusterJcl(
    jobName: string = "AUDVSDF1",
    clusterName: string = VSAM_CLUSTER_NAME,
    volume: string = "WORK01",
    user: string = "HERC01",
    password: string = "CUL8TR",
): string {
    return [
        ...makeJobCard(jobName, "VSAM-DEF-KSDS", user, password),
        `//STEP01   EXEC PGM=IDCAMS`,
        `//SYSPRINT DD SYSOUT=*`,
        `//WORK01   DD UNIT=3390,VOL=SER=${volume},DISP=OLD`,
        `//SYSIN    DD *`,
        `  DELETE ${clusterName} CLUSTER PURGE`,
        `  SET MAXCC = 0`,
        `  DEFINE CLUSTER (NAME(${clusterName}) -`,
        `         INDEXED -`,
        `         KEYS(28 0) -`,
        `         RECORDSIZE(160 160) -`,
        `         VOLUMES(${volume}) -`,
        `         TRACKS(20 10) -`,
        `         UNIQUE -`,
        `         FREESPACE(10 10) -`,
        `         SHAREOPTIONS(2 3)) -`,
        `       DATA (NAME(${clusterName}.DATA)) -`,
        `       INDEX (NAME(${clusterName}.INDEX))`,
        `/*`,
        "",
    ].join("\n");
}

/**
 * @deprecated BROKEN for 160-byte records on MVS 3.8j / Hercules TK5.
 *
 * JES2 card-reader truncates ALL inline DD * data to 80 bytes.
 * Feeding 160-byte lines into //SYSUT1 DD * causes IDCAMS to read
 * 80-byte records → REPRO fails with IDC3302I WRNG.LEN.RECORD.
 *
 * Use buildVsamFullSyncJcl() instead, which routes 2×80-byte half-records
 * through COBUCG (COBOL JOIN160) → SORT → IDCAMS REPRO correctly.
 *
 * This function is retained only for API backward-compatibility.
 * It will FAIL on live TK5 for any record longer than 80 bytes.
 */
export function buildVsamReproJcl(
    jobName: string = "AUDVSRP1",
    records: string[],
    clusterName: string = VSAM_CLUSTER_NAME,
    user: string = "HERC01",
    password: string = "CUL8TR",
): string {
    const validRecords = records.map((r) => r.padEnd(160, " ").slice(0, 160));

    return [
        ...makeJobCard(jobName, "VSAM-REPRO-KSDS", user, password),
        `//STEP01   EXEC PGM=IDCAMS`,
        `//SYSPRINT DD SYSOUT=*`,
        `//SYSUT1   DD *`,
        ...validRecords,
        `/*`,
        `//SYSIN    DD *`,
        `  REPRO INFILE(SYSUT1) -`,
        `        OUTDATASET(${clusterName})`,
        `/*`,
        "",
    ].join("\n");
}
