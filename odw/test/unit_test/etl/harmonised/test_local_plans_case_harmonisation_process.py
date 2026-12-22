import hashlib
import mock
import pytest
from pyspark.sql import functions as F
from pyspark.sql import DataFrame
from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
    ArrayType,
    IntegerType,
    LongType,
    BooleanType,
    TimestampType,
)
from odw.core.etl.transformation.harmonised.local_plans_case_harmonisation_process import (
    LocalPlansCaseHarmonisationProcess,
)
from odw.core.io.synapse_table_data_io import SynapseTableDataIO
from odw.test.util.session_util import PytestSparkSessionUtil
from odw.test.util.test_case import SparkTestCase
from datetime import datetime
from odw.test.util.assertion import assert_dataframes_equal
import json


def generate_standardised_schema():
    return StructType(
        [
            StructField("id", StringType(), True),
            StructField("caseReference", StringType(), True),
            StructField("planTitle", StringType(), True),
            StructField("planType", StringType(), True),
            StructField("planBand", LongType(), True),
            StructField("caseOfficerId", ArrayType(StringType(), True), True),
            StructField("lpaId", ArrayType(StringType(), True), True),
            StructField(
                "lpaContact",
                ArrayType(
                    StructType(
                        [
                            StructField("id", StringType(), True),
                            StructField("firstName", StringType(), True),
                            StructField("lastName", StringType(), True),
                            StructField("emailAddress", StringType(), True),
                            StructField("phone", StringType(), True),
                            StructField("pinsLpaCode", StringType(), True),
                            StructField("startDate", StringType(), True),
                            StructField("endDate", StringType(), True),
                        ]
                    ),
                    True,
                ),
                True,
            ),
            StructField(
                "caseProgrammeOfficer",
                ArrayType(
                    StructType(
                        [
                            StructField("id", StringType(), True),
                            StructField("firstName", StringType(), True),
                            StructField("lastName", StringType(), True),
                            StructField("emailAddress", StringType(), True),
                            StructField("phone", StringType(), True),
                            StructField("pinsLpaCode", StringType(), True),
                            StructField("startDate", StringType(), True),
                            StructField("endDate", StringType(), True),
                        ]
                    ),
                    True,
                ),
                True,
            ),
            StructField("intentionToCommenceDate", StringType(), True),
            StructField("expectedSubmissionForExaminationDate", StringType(), True),
            StructField("expectedPublicationDate", StringType(), True),
            StructField("createdDate", StringType(), True),
            StructField("deletedDate", StringType(), True),
            StructField("gateway1ExpectedDate", StringType(), True),
            StructField("gateway1ActualDate", StringType(), True),
            StructField("slaSentDate", StringType(), True),
            StructField("slaReceivedDate", StringType(), True),
            StructField("dsaCurrentAndValid", BooleanType(), True),
            StructField("gateway2ExpectedDate", StringType(), True),
            StructField("gateway2ActualDate", StringType(), True),
            StructField(
                "gateway2AssessorId",
                ArrayType(
                    StructType(
                        [
                            StructField("entraId", StringType(), True),
                            StructField("appointmentDate", StringType(), True),
                            StructField("endDate", StringType(), True),
                        ]
                    ),
                    True,
                ),
                True,
            ),
            StructField("gateway2ReportIssuedDate", StringType(), True),
            StructField("reportPublishedByLpaDate", StringType(), True),
            StructField("workshopDocumentUploadedDate", StringType(), True),
            StructField("gateway3ExpectedDate", StringType(), True),
            StructField("gateway3ActualDate", StringType(), True),
            StructField(
                "gateway3AssessorId",
                ArrayType(
                    StructType(
                        [
                            StructField("entraId", StringType(), True),
                            StructField("appointmentDate", StringType(), True),
                            StructField("endDate", StringType(), True),
                        ]
                    ),
                    True,
                ),
                True,
            ),
            StructField("completionDate", StringType(), True),
            StructField("actualSubmissionForExaminationDate", StringType(), True),
            StructField(
                "examiningInspectorId",
                ArrayType(
                    StructType(
                        [
                            StructField("entraId", StringType(), True),
                            StructField("appointmentDate", StringType(), True),
                            StructField("endDate", StringType(), True),
                        ]
                    ),
                    True,
                ),
                True,
            ),
            StructField("examinationWebsite", StringType(), True),
            StructField("letterSentToMHCLGDate", StringType(), True),
            StructField("letterIssueDate", StringType(), True),
            StructField("qaDate", StringType(), True),
            StructField(
                "qaInspectorId",
                ArrayType(
                    StructType(
                        [
                            StructField("entraId", StringType(), True),
                            StructField("appointmentDate", StringType(), True),
                            StructField("endDate", StringType(), True),
                        ]
                    ),
                    True,
                ),
                True,
            ),
            StructField("reportSentToPanelDate", StringType(), True),
            StructField("panelresponseToInspectorDate", StringType(), True),
            StructField("factCheckDateReceivedFromInspector", StringType(), True),
            StructField("factCheckDueDate", StringType(), True),
            StructField("factCheckActualDate", StringType(), True),
            StructField("factCheckReceivedBackFromLPADate", StringType(), True),
            StructField("finalReportIssueDate", StringType(), True),
            StructField(
                "planPauses",
                ArrayType(
                    StructType(
                        [
                            StructField("id", StringType(), True),
                            StructField("planPauseStartDate", StringType(), True),
                            StructField("planPauseEndDate", StringType(), True),
                        ]
                    ),
                    True,
                ),
                True,
            ),
            StructField("withdrawnDate", StringType(), True),
            StructField("examinationOutcome", StringType(), True),
            StructField("examinationOutcomeDate", StringType(), True),
            StructField("adoptionDate", StringType(), True),
            StructField("approvedForCilDate", StringType(), True),
            StructField("ingested_datetime", TimestampType(), True),
            StructField("expected_from", TimestampType(), True),
            StructField("expected_to", TimestampType(), True),
            StructField("message_id", StringType(), True),
            StructField("message_type", StringType(), True),
            StructField("message_enqueued_time_utc", StringType(), True),
            StructField("input_file", StringType(), True),
            StructField(
                "gateway3Submissions",
                ArrayType(
                    StructType(
                        [
                            StructField("id", StringType(), True),
                            StructField("decision", StringType(), True),
                            StructField("completionDate", StringType(), True),
                            StructField("submittedDate", StringType(), True),
                        ]
                    ),
                    True,
                ),
                True,
            ),
        ]
    )


def generate_standardised_row(**overrides):
    row = {
        "id": "a32d9599-a9b5-4af7-9749-bbe9039f5e7c",
        "caseReference": "PLAN-30771",
        "planTitle": "x2",
        "planType": "local_plans",
        "planBand": None,
        "caseOfficerId": ["14e17eb7-c786-4b00-bae6-8b19cf15c8b9"],
        "lpaId": ["lpa-3"],
        "lpaContact": [
            {
                "id": "0c894759-85aa-4529-bb98-ae4d8eb0e6b7",
                "firstName": "a",
                "lastName": "a",
                "emailAddress": "someemail@pins.gov.uk",
                "phone": "",
                "pinsLpaCode": "lpa-3",
                "startDate": None,
                "endDate": None,
            }
        ],
        "caseProgrammeOfficer": None,
        "intentionToCommenceDate": None,
        "expectedSubmissionForExaminationDate": None,
        "expectedPublicationDate": None,
        "createdDate": "2026-12-04T12:48:14.665Z",
        "deletedDate": None,
        "gateway1ExpectedDate": None,
        "gateway1ActualDate": None,
        "slaSentDate": None,
        "slaReceivedDate": None,
        "dsaCurrentAndValid": None,
        "gateway2ExpectedDate": None,
        "gateway2ActualDate": None,
        "gateway2AssessorId": [
            {
                "entraId": "id1",
                "appointmentDate": datetime(2026, 1, 1).isoformat(),
                "endDate": datetime(2026, 1, 3).isoformat(),
            },
            {
                "entraId": "id2",
                "appointmentDate": datetime(2026, 1, 2).isoformat(),
                "endDate": datetime(2026, 2, 1).isoformat(),
            },
        ],
        "gateway2ReportIssuedDate": None,
        "reportPublishedByLpaDate": None,
        "workshopDocumentUploadedDate": None,
        "gateway3ExpectedDate": None,
        "gateway3ActualDate": None,
        "gateway3AssessorId": [
            {
                "entraId": "id3",
                "appointmentDate": datetime(2026, 1, 3).isoformat(),
                "endDate": datetime(2026, 1, 4).isoformat(),
            }
        ],
        "completionDate": None,
        "actualSubmissionForExaminationDate": None,
        "examiningInspectorId": [
            {
                "entraId": "id4",
                "appointmentDate": datetime(2026, 1, 5).isoformat(),
                "endDate": datetime(2026, 2, 4).isoformat(),
            }
        ],
        "examinationWebsite": None,
        "letterSentToMHCLGDate": None,
        "letterIssueDate": None,
        "qaDate": None,
        "qaInspectorId": [
            {
                "entraId": "id5",
                "appointmentDate": datetime(2026, 1, 6).isoformat(),
                "endDate": datetime(2026, 6, 2).isoformat(),
            }
        ],
        "reportSentToPanelDate": None,
        "panelresponseToInspectorDate": None,
        "factCheckDateReceivedFromInspector": None,
        "factCheckDueDate": None,
        "factCheckActualDate": None,
        "factCheckReceivedBackFromLPADate": None,
        "finalReportIssueDate": None,
        "planPauses": [
            {
                "id": 42,
                "planPauseStartDate": datetime(
                    2026, 12, 4, 12, 48, 14, 665000
                ).isoformat(),
                "planPauseEndDate": datetime(
                    2026, 12, 4, 12, 48, 14, 665000
                ).isoformat(),
            }
        ],
        "withdrawnDate": None,
        "examinationOutcome": None,
        "examinationOutcomeDate": None,
        "adoptionDate": None,
        "approvedForCilDate": None,
        "ingested_datetime": datetime(2026, 12, 4, 12, 50, 32, 956000),
        "expected_from": datetime(2026, 12, 4, 17, 34, 59, 856272),
        "expected_to": datetime(2026, 12, 5, 17, 34, 59, 856272),
        "message_id": "a1dd242f174c480798c1c4c65905cb7a",
        "message_type": None,
        "message_enqueued_time_utc": "2026-12-04T12:50:32.956000+0000",
        "input_file": "abfss://odw-raw@pinsstodwdevuks9h80mb.dfs.core.windows.net/ServiceBus/plans-case/2026-12-04/plans-case_2026-12-04T12_50_33.718998+0000.json",
        "gateway3Submissions": [
            {
                "id": "39213e25-15ec-4e71-9647-4e4e77a9817f",
                "decision": "Resubmission required",
                "completionDate": datetime(2026, 12, 3, 12, 48, 14, 665000).isoformat(),
                "submittedDate": datetime(2026, 12, 4, 12, 48, 14, 665000).isoformat(),
            },
            {
                "id": "60645100-a4bf-43d8-b961-76fdcbfa80b7",
                "decision": "Resubmission required",
                "completionDate": datetime(2026, 12, 5, 12, 48, 14, 665000).isoformat(),
                "submittedDate": datetime(2026, 12, 6, 12, 48, 14, 665000).isoformat(),
            },
            {
                "id": "0a96d963-aed2-487d-b222-9e87075fd0e5",
                "decision": "Resubmission required",
                "completionDate": None,
                "submittedDate": None,
            },
        ],
    }
    row.update(overrides)
    return row


def generate_expected_harmonised_plans_case_schema():
    return StructType(
        [
            StructField("plans_case_id", LongType(), False),  # todo clarify nullability
            StructField("caseId", StringType(), True),
            StructField(
                "casework_fact_key", StringType(), True
            ),  # todo clarify nullability
            StructField("caseReference", StringType(), True),
            StructField("planTitle", StringType(), True),
            StructField("planType", StringType(), True),
            StructField("planBand", IntegerType(), True),
            StructField("intentionToCommenceDate", StringType(), True),
            StructField("expectedSubmissionForExaminationDate", TimestampType(), True),
            StructField("expectedPublicationDate", TimestampType(), True),
            StructField("createdDate", TimestampType(), True),
            StructField("updatedDate", TimestampType(), True),
            StructField("deletedDate", TimestampType(), True),
            StructField("gateway1ExpectedDate", TimestampType(), True),
            StructField("gateway1ActualDate", TimestampType(), True),
            StructField("slaSentDate", TimestampType(), True),
            StructField("slaReceivedDate", TimestampType(), True),
            StructField("dsaCurrentAndValid", StringType(), True),
            StructField("gateway2ExpectedDate", TimestampType(), True),
            StructField("gateway2ActualDate", TimestampType(), True),
            StructField("gateway2ReportIssuedDate", TimestampType(), True),
            StructField("reportPublishedByLpaDate", TimestampType(), True),
            StructField("workshopDocumentUploadedDate", TimestampType(), True),
            StructField("gateway3ExpectedDate", TimestampType(), True),
            StructField("gateway3ActualDate", TimestampType(), True),
            StructField("completionDate", TimestampType(), True),
            StructField("actualSubmissionForExaminationDate", TimestampType(), True),
            StructField("examinationWebsite", StringType(), True),
            StructField("letterSentToMHCLGDate", TimestampType(), True),
            StructField("letterIssueDate", TimestampType(), True),
            StructField("qaDate", TimestampType(), True),
            StructField("reportSentToPanelDate", TimestampType(), True),
            StructField("panelResponseToInspectorDate", TimestampType(), True),
            StructField("factCheckDateReceivedFromInspector", TimestampType(), True),
            StructField("factCheckDueDate", TimestampType(), True),
            StructField("factCheckActualDate", TimestampType(), True),
            StructField("factCheckReceivedBackFromLPADate", TimestampType(), True),
            StructField("finalReportIssueDate", TimestampType(), True),
            StructField("withdrawnDate", TimestampType(), True),
            StructField("examinationOutcome", StringType(), True),
            StructField("examinationOutcomeDate", TimestampType(), True),
            StructField("adoptionDate", TimestampType(), True),
            StructField("approvedForCilDate", TimestampType(), True),
            StructField("ODTSourceSystem", StringType(), False),
            StructField("SourceSystemID", StringType(), False),
            StructField("ingestionDate", TimestampType(), False),
            StructField("message_id", StringType(), True),
            StructField("validTo", TimestampType(), True),
            StructField("RowID", StringType(), True),
            StructField("isActive", StringType(), False),
        ]
    )


def generate_expected_harmonised_plans_case_row(**overrides):
    row = {
        "plans_case_id": 1,
        "caseId": "a32d9599-a9b5-4af7-9749-bbe9039f5e7c",
        "casework_fact_key": "2859ff892ccf93009dd53f2ebc972ed085fbb18d6b80a88f27901fd4dac8bdd3",  # Calculated from a SHA256 of relevant cols
        "caseReference": "PLAN-30771",
        "planTitle": "x2",
        "planType": "local_plans",
        "planBand": None,
        "intentionToCommenceDate": None,
        "expectedSubmissionForExaminationDate": None,
        "expectedPublicationDate": None,
        "createdDate": datetime(2026, 12, 4, 12, 48, 14, 665000),
        "updatedDate": None,
        "deletedDate": None,
        "gateway1ExpectedDate": None,
        "gateway1ActualDate": None,
        "slaSentDate": None,
        "slaReceivedDate": None,
        "dsaCurrentAndValid": None,
        "gateway2ExpectedDate": None,
        "gateway2ActualDate": None,
        "gateway2ReportIssuedDate": None,
        "reportPublishedByLpaDate": None,
        "workshopDocumentUploadedDate": None,
        "gateway3ExpectedDate": None,
        "gateway3ActualDate": None,
        "completionDate": None,
        "actualSubmissionForExaminationDate": None,
        "examinationWebsite": None,
        "letterSentToMHCLGDate": None,
        "letterIssueDate": None,
        "qaDate": None,
        "reportSentToPanelDate": None,
        "panelResponseToInspectorDate": None,
        "factCheckDateReceivedFromInspector": None,
        "factCheckDueDate": None,
        "factCheckActualDate": None,
        "factCheckReceivedBackFromLPADate": None,
        "finalReportIssueDate": None,
        "withdrawnDate": None,
        "examinationOutcome": None,
        "examinationOutcomeDate": None,
        "adoptionDate": None,
        "approvedForCilDate": None,
        "message_id": "a1dd242f174c480798c1c4c65905cb7a",
        "ODTSourceSystem": "plans",
        "SourceSystemID": "1",
        "ingestionDate": datetime(2026, 12, 14, 15, 36, 4, 795462),
        "validTo": None,
        "RowID": None,
        "isActive": "Y",
    }
    row.update(overrides)
    return row


def generate_expected_harmonised_plans_contact_schema():
    return StructType(
        [
            StructField("contact_id", LongType(), False),  # todo clarify nullability
            StructField("id", StringType(), True),
            StructField("contactRole", StringType(), False),
            StructField("firstName", StringType(), True),
            StructField("lastName", StringType(), True),
            StructField("emailAddress", StringType(), True),
            StructField("phone", StringType(), True),
            StructField("pinsLpaCode", StringType(), True),
            StructField("startDate", TimestampType(), True),
            StructField("endDate", TimestampType(), True),
            StructField("ODTSourceSystem", StringType(), False),
            StructField("SourceSystemID", StringType(), False),
            StructField("ingestionDate", TimestampType(), False),
            StructField("message_id", StringType(), True),
            StructField("validTo", TimestampType(), True),
            StructField("RowID", StringType(), True),
            StructField("isActive", StringType(), True),
        ]
    )


def generate_expected_harmonised_plans_contact_row(**overrides):
    row = {
        "contact_id": 1,
        "id": "0c894759-85aa-4529-bb98-ae4d8eb0e6b7",
        "contactRole": "lpa_contact",
        "firstName": "a",
        "lastName": "a",
        "emailAddress": "someemail@pins.gov.uk",
        "phone": "",
        "pinsLpaCode": "lpa-3",
        "startDate": None,
        "endDate": None,
        "message_id": "a1dd242f174c480798c1c4c65905cb7a",
        "ODTSourceSystem": "plans",
        "SourceSystemID": "1",
        "ingestionDate": datetime(2026, 12, 14, 15, 36, 4, 795462),
        "validTo": None,
        "RowID": None,
        "isActive": "Y",
    }
    row.update(overrides)
    return row


def generate_expected_harmonised_plans_case_lpa_row(**overrides):
    row = {
        "case_lpa_id": 1,
        "casework_fact_key": "2859ff892ccf93009dd53f2ebc972ed085fbb18d6b80a88f27901fd4dac8bdd3",  # Calculated from a SHA256 of relevant cols
        "pinsLpaCode": "lpa-3",
        "message_id": "a1dd242f174c480798c1c4c65905cb7a",
        "ODTSourceSystem": "plans",
        "SourceSystemID": "1",
        "ingestionDate": datetime(2026, 12, 14, 15, 36, 4, 795462),
        "validTo": None,
        "RowID": None,
        "isActive": "Y",
    }
    row.update(overrides)
    return row


def generate_expected_harmonised_plans_case_lpa_schema():
    return StructType(
        [
            StructField("case_lpa_id", LongType(), True),  # todo clarify nullability
            StructField(
                "casework_fact_key", StringType(), True
            ),  # todo clarify nullability
            StructField("pinsLpaCode", StringType(), True),
            StructField("SourceSystemID", StringType(), False),
            StructField("ingestionDate", TimestampType(), False),
            StructField("message_id", StringType(), True),
            StructField("validTo", TimestampType(), True),
            StructField("RowID", StringType(), True),
            StructField("isActive", StringType(), False),
        ]
    )


def generate_expected_harmonised_plans_case_contact_schema():
    return StructType(
        [
            StructField(
                "case_contact_id", LongType(), False
            ),  # todo clarify nullability
            StructField("casework_fact_key", StringType(), True),
            StructField("contact_id", LongType(), False),  # todo clarify nullability
            StructField("ODTSourceSystem", StringType(), False),
            StructField("SourceSystemID", StringType(), False),
            StructField("ingestionDate", TimestampType(), False),
            StructField("message_id", StringType(), True),
            StructField("validTo", TimestampType(), True),
            StructField("RowID", StringType(), True),
            StructField("isActive", StringType(), False),
        ]
    )


def generate_expected_harmonised_plans_case_contact_row(**overrides):
    row = {
        "case_contact_id": 1,
        "plans_case_id": 1,
        "casework_fact_key": "2859ff892ccf93009dd53f2ebc972ed085fbb18d6b80a88f27901fd4dac8bdd3",  # Calculated from a SHA256 of relevant cols
        "contact_id": 2,
        "message_id": "a1dd242f174c480798c1c4c65905cb7a",
        "createdDate": datetime(2026, 12, 4, 12, 48, 14, 665),
        "ODTSourceSystem": "plans",
        "SourceSystemID": "1",
        "ingestionDate": datetime(2026, 12, 14, 15, 36, 4, 795462),
        "validTo": None,
        "RowID": None,
        "isActive": "Y",
    }
    row.update(overrides)
    return row


def generate_expected_harmonised_casework_fact_schema():
    return StructType(
        [
            StructField(
                "casework_fact_id", LongType(), False
            ),  # todo clarify nullability
            StructField(
                "casework_fact_key", StringType(), True
            ),  # todo clarify nullability
            StructField("sourceUid", StringType(), True),
            StructField("reference", StringType(), True),
            StructField("caseworkType", StringType(), False),
            StructField("status", StringType(), True),
            StructField("createdDate", TimestampType(), True),
            StructField("ODTSourceSystem", StringType(), False),
            StructField("ingestionDate", TimestampType(), False),
            StructField("message_id", StringType(), True),
            StructField("validTo", TimestampType(), True),
            StructField("RowID", StringType(), True),
            StructField("isActive", StringType(), False),
        ]
    )


def generate_expected_harmonised_casework_fact_row(**overrides):
    row = {
        "casework_fact_id": 1,
        "casework_fact_key": "2859ff892ccf93009dd53f2ebc972ed085fbb18d6b80a88f27901fd4dac8bdd3",  # Calculated from a SHA256 of sourceUid and caseworkType
        "sourceUid": "a32d9599-a9b5-4af7-9749-bbe9039f5e7c",
        "reference": "PLAN-30771",
        "caseworkType": "local-plan",
        "createdDate": datetime(2026, 12, 4, 12, 48, 14, 665000),
        "status": None,
        "ODTSourceSystem": "plans",
        "message_id": "a1dd242f174c480798c1c4c65905cb7a",
        "ingestionDate": datetime(2026, 12, 14, 15, 36, 4, 795462),
        "validTo": None,
        "RowID": None,
        "isActive": "Y",
    }
    row.update(overrides)
    return row


def generate_expected_harmonised_plans_plan_pause_schema():
    return StructType(
        [
            StructField("plan_pause_id", LongType(), False),  # todo clarify nullability
            StructField(
                "casework_fact_key", StringType(), True
            ),  # todo clarify nullability
            StructField("pause_id", StringType(), True),
            StructField("planPauseStartDate", TimestampType(), True),
            StructField("planPauseEndDate", TimestampType(), True),
            StructField("SourceSystemID", StringType(), False),
            StructField("ingestionDate", TimestampType(), False),
            StructField("message_id", StringType(), True),
            StructField("validTo", TimestampType(), True),
            StructField("RowID", StringType(), True),
            StructField("isActive", StringType(), False),
        ]
    )


def generate_expected_harmonised_plans_plan_pause_row(**overrides):
    row = {
        "plan_pause_id": 1,
        "casework_fact_key": "2859ff892ccf93009dd53f2ebc972ed085fbb18d6b80a88f27901fd4dac8bdd3",  # Calculated from a SHA256 of sourceUid and caseworkType
        "pause_id": "42",
        "planPauseStartDate": datetime(2026, 12, 4, 12, 48, 14, 665000),
        "planPauseEndDate": datetime(2026, 12, 4, 12, 48, 14, 665000),
        "SourceSystemID": "1",
        "message_id": "a1dd242f174c480798c1c4c65905cb7a",
        "ingestionDate": datetime(2026, 12, 14, 15, 36, 4, 795462),
        "validTo": None,
        "RowID": None,
        "isActive": "Y",
    }
    row.update(overrides)
    return row


def generate_expected_harmonised_plans_gateway3_submission_history_schema():
    return StructType(
        [
            StructField(
                "gateway3_submission_history_id", LongType(), False
            ),  # todo clarify nullability
            StructField(
                "casework_fact_key", StringType(), True
            ),  # todo clarify nullability
            StructField("gateway3_submission_id", StringType(), True),
            StructField("decision", StringType(), True),
            StructField("completionDate", TimestampType(), True),
            StructField("submittedDate", TimestampType(), True),
            StructField("SourceSystemID", StringType(), False),
            StructField("ingestionDate", TimestampType(), False),
            StructField("message_id", StringType(), True),
            StructField("validTo", TimestampType(), True),
            StructField("RowID", StringType(), True),
            StructField("isActive", StringType(), False),
        ]
    )


def generate_expected_harmonised_plans_gateway3_submission_history_row(**overrides):
    row = {
        "gateway3_submission_history_id": 1,
        "casework_fact_key": "2859ff892ccf93009dd53f2ebc972ed085fbb18d6b80a88f27901fd4dac8bdd3",  # Calculated from a SHA256 of sourceUid and caseworkType
        "gateway3_submission_id": "39213e25-15ec-4e71-9647-4e4e77a9817f",
        "decision": "Resubmission required",
        "completionDate": datetime(2026, 12, 3, 12, 48, 14, 665000),
        "submittedDate": datetime(2026, 12, 4, 12, 48, 14, 665000),
        "SourceSystemID": "1",
        "message_id": "a1dd242f174c480798c1c4c65905cb7a",
        "ingestionDate": datetime(2026, 12, 14, 15, 36, 4, 795462),
        "validTo": None,
        "RowID": None,
        "isActive": "Y",
    }
    row.update(overrides)
    return row


def generate_expected_harmonised_plans_case_case_officer_schema():
    return StructType(
        [
            StructField(
                "case_case_officer_id", LongType(), False
            ),  # todo clarify nullability
            StructField(
                "casework_fact_key", StringType(), True
            ),  # todo clarify nullability
            StructField("caseOfficerId", StringType(), True),
            StructField("SourceSystemID", StringType(), False),
            StructField("ingestionDate", TimestampType(), False),
            StructField("message_id", StringType(), True),
            StructField("validTo", TimestampType(), True),
            StructField("RowID", StringType(), True),
            StructField("isActive", StringType(), False),
        ]
    )


def generate_expected_harmonised_plans_case_case_officer_row(**overrides):
    row = {
        "case_case_officer_id": 1,
        "casework_fact_key": "2859ff892ccf93009dd53f2ebc972ed085fbb18d6b80a88f27901fd4dac8bdd3",  # Calculated from a SHA256 of sourceUid and caseworkType
        "caseOfficerId": "14e17eb7-c786-4b00-bae6-8b19cf15c8b9",
        "SourceSystemID": "1",
        "message_id": "a1dd242f174c480798c1c4c65905cb7a",
        "ingestionDate": datetime(2026, 12, 14, 15, 36, 4, 795462),
        "validTo": None,
        "RowID": None,
        "isActive": "Y",
    }
    row.update(overrides)
    return row


def generate_expected_harmonised_plans_case_inspector_schema():
    return StructType(
        [
            StructField(
                "case_inspector_id", LongType(), False
            ),  # todo clarify nullability
            StructField(
                "casework_fact_key", StringType(), True
            ),  # todo clarify nullability
            StructField("inspector_id", StringType(), True),
            StructField("inspector_role", StringType(), False),
            StructField("appointmentDate", TimestampType(), True),
            StructField("endDate", TimestampType(), True),
            StructField("SourceSystemID", StringType(), False),
            StructField("ingestionDate", TimestampType(), False),
            StructField("message_id", StringType(), True),
            StructField("validTo", TimestampType(), True),
            StructField("RowID", StringType(), True),
            StructField("isActive", StringType(), False),
        ]
    )


def generate_expected_harmonised_plans_case_inspector_row(**overrides):
    row = {
        "case_inspector_id": 1,
        "casework_fact_key": "2859ff892ccf93009dd53f2ebc972ed085fbb18d6b80a88f27901fd4dac8bdd3",  # Calculated from a SHA256 of sourceUid and caseworkType
        "inspector_id": None,
        "inspector_role": "",
        "appointmentDate": None,
        "endDate": None,
        "SourceSystemID": "1",
        "message_id": "a1dd242f174c480798c1c4c65905cb7a",
        "ingestionDate": datetime(2026, 12, 14, 15, 36, 4, 795462),
        "validTo": None,
        "RowID": None,
        "isActive": "Y",
    }
    row.update(overrides)
    return row


MOCK_TIMESTAMP = datetime(2025, 1, 1)


class TestLocalPlansCaseHarmonisationProcess(SparkTestCase):
    def test__local_plans_case_harmonisation__get_name__returns_expected_name(
        self,
    ):
        spark = PytestSparkSessionUtil().get_spark_session()
        inst = LocalPlansCaseHarmonisationProcess(spark)

        assert inst.get_name() == "Local Plans Case Harmonisation Process"

    def test__local_plans_case_harmonisation_process__loads_standardised_table(self):
        spark = PytestSparkSessionUtil().get_spark_session()
        mock_standardised_data = spark.createDataFrame(
            [generate_standardised_row()],
            schema=generate_standardised_schema(),
        )
        expected_result = spark.createDataFrame(
            [generate_standardised_row()],
            schema=generate_standardised_schema(),
        )

        def mock_load_dataframe(inst, **kwargs):
            database_name = kwargs.get("database_name")
            table_name = kwargs.get("table_name")
            if database_name == "odw_standardised_db" and table_name == "sb_plans_case":
                return mock_standardised_data
            return None

        with mock.patch.object(SynapseTableDataIO, "read", mock_load_dataframe):
            inst = LocalPlansCaseHarmonisationProcess(spark)
            actual_result = inst.load_data()
            assert_dataframes_equal(
                expected_result, actual_result.get("sb_plans_case", None)
            )

    def test__local_plans_case_harmonisation_process__filters_standardised_data_that_has_already_been_harmonised(
        self,
    ):
        spark = PytestSparkSessionUtil().get_spark_session()
        mock_standardised_data = spark.createDataFrame(
            [
                generate_standardised_row(),
                generate_standardised_row(
                    message_id="plans_case_contact_id"
                ),  # Should be filtered out
                generate_standardised_row(
                    message_id="plans_gateway3_submission_history_id"
                ),  # Should be filtered out
                generate_standardised_row(
                    message_id="plans_contact_id"
                ),  # Should be filtered out
                generate_standardised_row(
                    message_id="plans_case_lpa_id"
                ),  # Should be filtered out
                generate_standardised_row(
                    message_id="plans_case_id"
                ),  # Should be filtered out
                generate_standardised_row(
                    message_id="plans_case_case_officer_id"
                ),  # Should be filtered out
                generate_standardised_row(
                    message_id="plans_case_inspector_id"
                ),  # Should be filtered out
                generate_standardised_row(
                    message_id="casework_fact_id"
                ),  # Should be filtered out
            ],
            schema=generate_standardised_schema(),
        )
        expected_result = spark.createDataFrame(
            [generate_standardised_row()],
            schema=generate_standardised_schema(),
        )

        def mock_load_dataframe(inst, **kwargs):
            database_name = kwargs.get("database_name")
            table_name = kwargs.get("table_name")
            if database_name == "odw_standardised_db" and table_name == "sb_plans_case":
                return mock_standardised_data
            message_id_map = {
                "plans_case_contact": "plans_case_contact_id",
                "plans_gateway3_submission_history": "plans_gateway3_submission_history_id",
                "plans_contact": "plans_contact_id",
                "plans_case_lpa": "plans_case_lpa_id",
                "plans_case": "plans_case_id",
                "plans_case_case_officer": "plans_case_case_officer_id",
                "plans_case_inspector": "plans_case_inspector_id",
                "plans_plan_pause": "plans_plan_pause_id",
                "casework_fact": "casework_fact_id",
            }
            message_id = message_id_map.get(table_name, None)
            if message_id:
                return spark.createDataFrame(
                    [{"id": 1, "message_id": message_id}],
                    schema=StructType(
                        [
                            StructField("id", IntegerType(), True),
                            StructField("message_id", StringType(), True),
                        ]
                    ),
                )
            return None

        with mock.patch.object(SynapseTableDataIO, "read", mock_load_dataframe):
            inst = LocalPlansCaseHarmonisationProcess(spark)
            actual_result = inst.load_data()
            assert_dataframes_equal(
                expected_result, actual_result.get("sb_plans_case", None)
            )

    def test__local_plans_case_harmonisation_process__fails_if_standardised_data_is_missing(
        self,
    ):
        spark = PytestSparkSessionUtil().get_spark_session()
        mock_standardised_data = None
        with mock.patch.object(
            SynapseTableDataIO, "read", return_value=mock_standardised_data
        ):
            with pytest.raises(RuntimeError):
                inst = LocalPlansCaseHarmonisationProcess(spark)
                inst.load_data()

    def test__local_plans_case_harmonisation_process__produces_plans_case_table(self):
        spark = PytestSparkSessionUtil().get_spark_session()
        mock_standardised_data = spark.createDataFrame(
            [generate_standardised_row()],
            schema=generate_standardised_schema(),
        )
        uncomparable_cols = ("ingestionDate", "plans_case_id")
        expected_harmonised_data = spark.createDataFrame(
            [generate_expected_harmonised_plans_case_row()],
            schema=generate_expected_harmonised_plans_case_schema(),
        ).drop(*uncomparable_cols)
        inst = LocalPlansCaseHarmonisationProcess(spark)
        data_to_write, _ = inst.process(
            source_data={
                "sb_plans_case": mock_standardised_data,
                "harmonised_plans_case": None,
                "harmonised_plans_contact": None,
                "harmonised_plans_case_contact": None,
                "harmonised_plans_case_lpa": None,
                "harmonised_plans_case_inspector": None,
                "harmonised_plans_case_case_officer": None,
                "harmonised_plans_plan_pause": None,
                "harmonised_plans_gateway3_submission_history": None,
                "harmonised_casework_fact": None,
            }
        )
        assert_dataframes_equal(
            expected_harmonised_data,
            data_to_write.get("odw_harmonised_db.plans_case")
            .get("data")
            .drop(*uncomparable_cols),
        )

    def test__local_plans_case_harmonisation_process__produces_plans_contact_table(
        self,
    ):
        spark = PytestSparkSessionUtil().get_spark_session()
        mock_standardised_data = spark.createDataFrame(
            [generate_standardised_row()],
            schema=generate_standardised_schema(),
        )
        uncomparable_cols = ("ingestionDate", "contact_id")
        expected_harmonised_data = spark.createDataFrame(
            [generate_expected_harmonised_plans_contact_row()],
            schema=generate_expected_harmonised_plans_contact_schema(),
        ).drop(*uncomparable_cols)
        inst = LocalPlansCaseHarmonisationProcess(spark)
        data_to_write, _ = inst.process(
            source_data={
                "sb_plans_case": mock_standardised_data,
                "harmonised_plans_case": None,
                "harmonised_plans_contact": None,
                "harmonised_plans_case_contact": None,
                "harmonised_plans_case_lpa": None,
                "harmonised_plans_case_inspector": None,
                "harmonised_plans_case_case_officer": None,
                "harmonised_plans_plan_pause": None,
                "harmonised_plans_gateway3_submission_history": None,
                "harmonised_casework_fact": None,
            }
        )
        assert_dataframes_equal(
            expected_harmonised_data,
            data_to_write.get("odw_harmonised_db.plans_contact")
            .get("data")
            .drop(*uncomparable_cols),
        )

    def test__local_plans_case_harmonisation_process__produces_plans_case_lpa_table(
        self,
    ):
        spark = PytestSparkSessionUtil().get_spark_session()
        mock_standardised_data = spark.createDataFrame(
            [generate_standardised_row()],
            schema=generate_standardised_schema(),
        )
        uncomparable_cols = ("ingestionDate", "case_lpa_id")
        expected_harmonised_data = spark.createDataFrame(
            [generate_expected_harmonised_plans_case_lpa_row()],
            schema=generate_expected_harmonised_plans_case_lpa_schema(),
        ).drop(*uncomparable_cols)
        inst = LocalPlansCaseHarmonisationProcess(spark)
        data_to_write, _ = inst.process(
            source_data={
                "sb_plans_case": mock_standardised_data,
                "harmonised_plans_case": None,
                "harmonised_plans_contact": None,
                "harmonised_plans_case_contact": None,
                "harmonised_plans_case_lpa": None,
                "harmonised_plans_case_inspector": None,
                "harmonised_plans_case_case_officer": None,
                "harmonised_plans_plan_pause": None,
                "harmonised_plans_gateway3_submission_history": None,
                "harmonised_casework_fact": None,
            }
        )
        assert_dataframes_equal(
            expected_harmonised_data,
            data_to_write.get("odw_harmonised_db.plans_case_lpa")
            .get("data")
            .drop(*uncomparable_cols),
        )

    def test__local_plans_case_harmonisation_process__produces_plans_case_contact_table(
        self,
    ):
        spark = PytestSparkSessionUtil().get_spark_session()
        mock_standardised_data = spark.createDataFrame(
            [generate_standardised_row()],
            schema=generate_standardised_schema(),
        )
        uncomparable_cols = (
            "ingestionDate",
            "case_contact_id",
            "plans_case_id",
            "contact_id",
        )
        inst = LocalPlansCaseHarmonisationProcess(spark)
        data_to_write, _ = inst.process(
            source_data={
                "sb_plans_case": mock_standardised_data,
                "harmonised_plans_case": None,
                "harmonised_plans_contact": None,
                "harmonised_plans_case_contact": None,
                "harmonised_plans_case_lpa": None,
                "harmonised_plans_case_inspector": None,
                "harmonised_plans_case_case_officer": None,
                "harmonised_plans_plan_pause": None,
                "harmonised_plans_gateway3_submission_history": None,
                "harmonised_casework_fact": None,
            }
        )
        # Extract the plans_case_id and contact_id from the base harmonised tables
        plans_case_df: DataFrame | None = data_to_write.get(
            "odw_harmonised_db.plans_case", {}
        ).get("data", None)
        plans_contact_df: DataFrame | None = data_to_write.get(
            "odw_harmonised_db.plans_contact", {}
        ).get("data", None)
        if not plans_case_df:
            pytest.fail("Expected 'odw_harmonised_db.plans_case' data but was missing")
        if not plans_contact_df:
            pytest.fail(
                "Expected 'odw_harmonised_db.plans_contact' data but was missing"
            )
        plans_case_data = plans_case_df.collect()[0]
        plans_contact_data = plans_contact_df.collect()[0]
        expected_plans_case_id = plans_case_data["plans_case_id"]
        expected_plans_contact_id = plans_contact_data["contact_id"]
        expected_harmonised_data = spark.createDataFrame(
            [
                generate_expected_harmonised_plans_case_contact_row(
                    plans_case_id=expected_plans_case_id,
                    contact_id=expected_plans_contact_id,
                )
            ],
            schema=generate_expected_harmonised_plans_case_contact_schema(),
        ).drop(*uncomparable_cols)
        assert_dataframes_equal(
            expected_harmonised_data,
            data_to_write.get("odw_harmonised_db.plans_case_contact")
            .get("data")
            .drop(*uncomparable_cols),
        )

    def test__local_plans_case_harmonisation_process__produces_casework_fact_table(
        self,
    ):
        spark = PytestSparkSessionUtil().get_spark_session()
        mock_standardised_data = spark.createDataFrame(
            [generate_standardised_row()],
            schema=generate_standardised_schema(),
        )
        uncomparable_cols = ("ingestionDate", "casework_fact_id")
        expected_harmonised_data = spark.createDataFrame(
            [generate_expected_harmonised_casework_fact_row()],
            schema=generate_expected_harmonised_casework_fact_schema(),
        ).drop(*uncomparable_cols)
        inst = LocalPlansCaseHarmonisationProcess(spark)
        data_to_write, _ = inst.process(
            source_data={
                "sb_plans_case": mock_standardised_data,
                "harmonised_plans_case": None,
                "harmonised_plans_contact": None,
                "harmonised_plans_case_contact": None,
                "harmonised_plans_case_lpa": None,
                "harmonised_plans_case_inspector": None,
                "harmonised_plans_case_case_officer": None,
                "harmonised_plans_plan_pause": None,
                "harmonised_plans_gateway3_submission_history": None,
                "harmonised_casework_fact": None,
            }
        )
        assert_dataframes_equal(
            expected_harmonised_data,
            data_to_write.get("odw_harmonised_db.casework_fact")
            .get("data")
            .drop(*uncomparable_cols),
        )

    def test__local_plans_case_harmonisation_process__produces_plans_plan_pauses_table(
        self,
    ):
        spark = PytestSparkSessionUtil().get_spark_session()
        mock_standardised_data = spark.createDataFrame(
            [generate_standardised_row()],
            schema=generate_standardised_schema(),
        )
        uncomparable_cols = ("ingestionDate", "plan_pause_id")
        expected_harmonised_data = spark.createDataFrame(
            [generate_expected_harmonised_plans_plan_pause_row()],
            schema=generate_expected_harmonised_plans_plan_pause_schema(),
        ).drop(*uncomparable_cols)
        inst = LocalPlansCaseHarmonisationProcess(spark)
        data_to_write, _ = inst.process(
            source_data={
                "sb_plans_case": mock_standardised_data,
                "harmonised_plans_case": None,
                "harmonised_plans_contact": None,
                "harmonised_plans_case_contact": None,
                "harmonised_plans_case_lpa": None,
                "harmonised_plans_case_inspector": None,
                "harmonised_plans_case_case_officer": None,
                "harmonised_plans_plan_pause": None,
                "harmonised_plans_gateway3_submission_history": None,
                "harmonised_casework_fact": None,
            }
        )
        assert_dataframes_equal(
            expected_harmonised_data,
            data_to_write.get("odw_harmonised_db.plans_plan_pause")
            .get("data")
            .drop(*uncomparable_cols),
        )

    def test__local_plans_case_harmonisation_process__produces_plans_gateway3_submission_history_table(
        self,
    ):
        spark = PytestSparkSessionUtil().get_spark_session()
        mock_standardised_data = spark.createDataFrame(
            [generate_standardised_row()],
            schema=generate_standardised_schema(),
        )
        uncomparable_cols = ("ingestionDate", "gateway3_submission_history_id")
        expected_harmonised_data = spark.createDataFrame(
            [
                generate_expected_harmonised_plans_gateway3_submission_history_row(),
                generate_expected_harmonised_plans_gateway3_submission_history_row(
                    gateway3_submission_id="60645100-a4bf-43d8-b961-76fdcbfa80b7",
                    completionDate=datetime(2026, 12, 5, 12, 48, 14, 665000),
                    submittedDate=datetime(2026, 12, 6, 12, 48, 14, 665000),
                ),
                generate_expected_harmonised_plans_gateway3_submission_history_row(
                    gateway3_submission_id="0a96d963-aed2-487d-b222-9e87075fd0e5",
                    completionDate=None,
                    submittedDate=None,
                ),
            ],
            schema=generate_expected_harmonised_plans_gateway3_submission_history_schema(),
        ).drop(*uncomparable_cols)
        inst = LocalPlansCaseHarmonisationProcess(spark)
        data_to_write, _ = inst.process(
            source_data={
                "sb_plans_case": mock_standardised_data,
                "harmonised_plans_case": None,
                "harmonised_plans_contact": None,
                "harmonised_plans_case_contact": None,
                "harmonised_plans_case_lpa": None,
                "harmonised_plans_case_inspector": None,
                "harmonised_plans_case_case_officer": None,
                "harmonised_plans_plan_pause": None,
                "harmonised_plans_gateway3_submission_history": None,
                "harmonised_casework_fact": None,
            }
        )
        assert_dataframes_equal(
            expected_harmonised_data,
            data_to_write.get("odw_harmonised_db.plans_gateway3_submission_history")
            .get("data")
            .drop(*uncomparable_cols),
        )

    def test__local_plans_case_harmonisation_process__produces_plans_case_case_officer_table(
        self,
    ):
        spark = PytestSparkSessionUtil().get_spark_session()
        mock_standardised_data = spark.createDataFrame(
            [generate_standardised_row()],
            schema=generate_standardised_schema(),
        )
        uncomparable_cols = ("ingestionDate", "case_case_officer_id")
        expected_harmonised_data = spark.createDataFrame(
            [
                generate_expected_harmonised_plans_case_case_officer_row(),
            ],
            schema=generate_expected_harmonised_plans_case_case_officer_schema(),
        ).drop(*uncomparable_cols)
        inst = LocalPlansCaseHarmonisationProcess(spark)
        data_to_write, _ = inst.process(
            source_data={
                "sb_plans_case": mock_standardised_data,
                "harmonised_plans_case": None,
                "harmonised_plans_contact": None,
                "harmonised_plans_case_contact": None,
                "harmonised_plans_case_lpa": None,
                "harmonised_plans_case_inspector": None,
                "harmonised_plans_case_case_officer": None,
                "harmonised_plans_plan_pause": None,
                "harmonised_plans_gateway3_submission_history": None,
                "harmonised_casework_fact": None,
            }
        )
        assert_dataframes_equal(
            expected_harmonised_data,
            data_to_write.get("odw_harmonised_db.plans_case_case_officer")
            .get("data")
            .drop(*uncomparable_cols),
        )

    def test__local_plans_case_harmonisation_process__produces_plans_case_inspector_table(
        self,
    ):
        spark = PytestSparkSessionUtil().get_spark_session()
        mock_standardised_data = spark.createDataFrame(
            [generate_standardised_row()],
            schema=generate_standardised_schema(),
        )
        uncomparable_cols = ("ingestionDate", "case_inspector_id")
        expected_harmonised_data = spark.createDataFrame(
            [
                generate_expected_harmonised_plans_case_inspector_row(
                    inspector_id="id1",
                    appointmentDate=datetime(2026, 1, 1),
                    endDate=datetime(2026, 1, 3),
                    inspector_role="Gateway 2 assessor",
                ),
                generate_expected_harmonised_plans_case_inspector_row(
                    inspector_id="id2",
                    appointmentDate=datetime(2026, 1, 2),
                    endDate=datetime(2026, 2, 1),
                    inspector_role="Gateway 2 assessor",
                ),
                generate_expected_harmonised_plans_case_inspector_row(
                    inspector_id="id3",
                    appointmentDate=datetime(2026, 1, 3),
                    endDate=datetime(2026, 1, 4),
                    inspector_role="Gateway 3 assessor",
                ),
                generate_expected_harmonised_plans_case_inspector_row(
                    inspector_id="id4",
                    appointmentDate=datetime(2026, 1, 5),
                    endDate=datetime(2026, 2, 4),
                    inspector_role="Examining inspector",
                ),
                generate_expected_harmonised_plans_case_inspector_row(
                    inspector_id="id5",
                    appointmentDate=datetime(2026, 1, 6),
                    endDate=datetime(2026, 6, 2),
                    inspector_role="QA inspector",
                ),
            ],
            schema=generate_expected_harmonised_plans_case_inspector_schema(),
        ).drop(*uncomparable_cols)
        inst = LocalPlansCaseHarmonisationProcess(spark)
        data_to_write, _ = inst.process(
            source_data={
                "sb_plans_case": mock_standardised_data,
                "harmonised_plans_case": None,
                "harmonised_plans_contact": None,
                "harmonised_plans_case_contact": None,
                "harmonised_plans_case_lpa": None,
                "harmonised_plans_case_inspector": None,
                "harmonised_plans_case_case_officer": None,
                "harmonised_plans_plan_pause": None,
                "harmonised_plans_gateway3_submission_history": None,
                "harmonised_casework_fact": None,
            }
        )
        assert_dataframes_equal(
            expected_harmonised_data,
            data_to_write.get("odw_harmonised_db.plans_case_inspector")
            .get("data")
            .drop(*uncomparable_cols),
        )

    def test__local_plans_case_harmonisation_process__produces_plans_case_table_when_harmonised_data_already_exists(
        self,
    ):
        """
        - Given I have 2 existing cases in the harmonised table
        - When I try to load standardised data that
            - Holds one unchanged case
            - One modified case
            - One new case
        - Then
            - The old record for the modified case is marked as inactive
            - A new entry is added for the modified case
            - A new entry is added for the new case
        """
        spark = PytestSparkSessionUtil().get_spark_session()
        mock_standardised_data = spark.createDataFrame(
            [
                generate_standardised_row(
                    id="1"
                ),  # A row that already exists in harmonised and has not been modified - should be dropped
                generate_standardised_row(
                    id="2", planBand=2
                ),  # A row that already exists in harmonised but has been modified
                generate_standardised_row(
                    id="3"
                ),  # A new row that should be added to the harmonised table
            ],
            schema=generate_standardised_schema(),
        )
        mock_harmonised_data = spark.createDataFrame(
            [
                generate_expected_harmonised_plans_case_row(
                    plans_case_id=1,
                    caseId="1",
                    casework_fact_key="a1ebf43414ba81de3371e314deab1cfd3363a9f7142dfefa301f65b35f392f05",
                ),  # A row that already exists and has not been modified
                generate_expected_harmonised_plans_case_row(
                    plans_case_id=2,
                    caseId="2",
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # A row that already exists but has been modified
                generate_expected_harmonised_plans_case_row(
                    plans_case_id=4,
                    caseId="14",
                    casework_fact_key="EXISTING_CASEWORK_FACT_KEY",
                ),  # A row that already exists and is not included in the standardised data, so should be dropped from the output
            ],
            schema=generate_expected_harmonised_plans_case_schema(),
        )
        uncomparable_cols = ("ingestionDate", "plans_case_id")  # , "casework_fact_key")
        expected_harmonised_data = spark.createDataFrame(
            [
                # generate_expected_harmonised_plans_case_row(plans_case_id=1, caseId="1", isActive="Y", casework_fact_key="a1ebf43414ba81de3371e314deab1cfd3363a9f7142dfefa301f65b35f392f05"),  # Not modified so no changes
                generate_expected_harmonised_plans_case_row(
                    plans_case_id=2,
                    caseId="2",
                    isActive="N",
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                    validTo=datetime(2025, 1, 1),
                ),  # Out of date record for caseId2
                generate_expected_harmonised_plans_case_row(
                    caseId="2",
                    planBand=2,
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # Current record for caseId 2
                generate_expected_harmonised_plans_case_row(
                    caseId="3",
                    casework_fact_key="e428c036d4d833fd671933e94f64ac33586017d885c89c5838f9e64bd683b454",
                ),  # New record from the standardised table
            ],
            schema=generate_expected_harmonised_plans_case_schema(),
        ).drop(*uncomparable_cols)
        inst = LocalPlansCaseHarmonisationProcess(spark)
        with mock.patch.object(
            F, "current_timestamp", return_value=F.lit(MOCK_TIMESTAMP)
        ):
            data_to_write, _ = inst.process(
                source_data={
                    "sb_plans_case": mock_standardised_data,
                    "harmonised_plans_case": mock_harmonised_data,
                    "harmonised_plans_contact": None,
                    "harmonised_plans_case_contact": None,
                    "harmonised_plans_case_lpa": None,
                    "harmonised_plans_case_inspector": None,
                    "harmonised_plans_case_case_officer": None,
                    "harmonised_plans_plan_pause": None,
                    "harmonised_plans_gateway3_submission_history": None,
                    "harmonised_casework_fact": None,
                }
            )
        actual_harmonised_data: DataFrame = data_to_write.get(
            "odw_harmonised_db.plans_case"
        ).get("data")
        assert_dataframes_equal(
            expected_harmonised_data,
            actual_harmonised_data.drop(*uncomparable_cols),
        )
        # Check generated plans_case_ids are unique, and that the plans_case_id for the out of date row is left unchanged
        actual_ids = actual_harmonised_data.select(
            "plans_case_id", "caseId", "validTo"
        ).collect()
        assert (
            len(
                [
                    x
                    for x in actual_ids
                    if x["plans_case_id"] == 2
                    and x["caseId"] == "2"
                    and x["validTo"] == datetime(2025, 1, 1)
                ]
            )
            == 1
        ), f"plans_case_id should be left unchanged for rows that marked as out of date"
        assert len(set(actual_ids)) == 3, (
            f"Expected each plans_case_id to be unique, but there are some duplicates in {actual_ids}"
        )

    def test__local_plans_case_harmonisation_process__produces_plans_contact_table_when_harmonised_data_already_exists(
        self,
    ):
        """
        - Given I have 2 existing cases in the harmonised table
        - When I try to load standardised data that
            - Holds one unchanged case
            - One modified case
            - One new case
        - Then
            - The old record for the modified case is marked as inactive
            - A new entry is added for the modified case
            - A new entry is added for the new case
        """
        spark = PytestSparkSessionUtil().get_spark_session()
        mock_standardised_data = spark.createDataFrame(
            [
                generate_standardised_row(
                    id="1",
                    lpaContact=[
                        {
                            "id": "contact-1",
                            "firstName": "Sheev",
                            "lastName": "Palpatine",
                            "emailAddress": "someemail@pins.gov.uk",
                            "phone": "",
                            "pinsLpaCode": "lpa-3",
                            "startDate": None,
                            "endDate": None,
                        }
                    ],
                    caseProgrammeOfficer=[],
                ),  # A row that already exists in harmonised and has not been modified - should be dropped
                generate_standardised_row(
                    id="2",
                    planBand=2,
                    lpaContact=[
                        {
                            "id": "contact-2",
                            "firstName": "Anakin",
                            "lastName": "Skywalker",
                            "emailAddress": "someemail@pins.gov.uk",
                            "phone": "",
                            "pinsLpaCode": "lpa-3",
                            "startDate": None,
                            "endDate": None,
                        },  # Unmodified
                        {
                            "id": "contact-3",
                            "firstName": "Hego",
                            "lastName": "Damask",
                            "emailAddress": "someemail@pins.gov.uk",
                            "phone": "",
                            "pinsLpaCode": "lpa-3",
                            "startDate": None,
                            "endDate": None,
                        },  # Modified
                        # contact-4 will be deleted
                        {
                            "id": "contact-5",
                            "firstName": "Darth",
                            "lastName": "Tenebrous",
                            "emailAddress": "someemail@pins.gov.uk",
                            "phone": "",
                            "pinsLpaCode": "lpa-3",
                            "startDate": None,
                            "endDate": None,
                        },  # Added
                    ],
                    caseProgrammeOfficer=[],
                ),  # A row that already exists in harmonised but has been modified
                generate_standardised_row(
                    id="3",
                    lpaContact=[
                        {
                            "id": "contact-6",
                            "firstName": "Darth",
                            "lastName": "Bane",
                            "emailAddress": "someemail@pins.gov.uk",
                            "phone": "",
                            "pinsLpaCode": "lpa-3",
                            "startDate": None,
                            "endDate": None,
                        }
                    ],
                    caseProgrammeOfficer=[],
                ),  # A new row that should be added to the harmonised table
            ],
            schema=generate_standardised_schema(),
        )
        mock_harmonised_data = spark.createDataFrame(
            [
                generate_expected_harmonised_plans_contact_row(
                    contact_id=1,
                    id="contact-1",
                    firstName="Sheev",
                    lastName="Palpatine",
                    emailAddress="someemail@pins.gov.uk",
                    phone="",
                    pinsLpaCode="lpa-3",
                    startDate=None,
                    endDate=None,
                    casework_fact_key="a1ebf43414ba81de3371e314deab1cfd3363a9f7142dfefa301f65b35f392f05",
                ),  # A row that already exists and has not been modified
                generate_expected_harmonised_plans_contact_row(
                    contact_id=2,
                    id="contact-2",
                    firstName="Anakin",
                    lastName="Skywalker",
                    emailAddress="someemail@pins.gov.uk",
                    phone="",
                    pinsLpaCode="lpa-3",
                    startDate=None,
                    endDate=None,
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # A row that already exists and will not be modified
                generate_expected_harmonised_plans_contact_row(
                    contact_id=3,
                    id="contact-3",
                    firstName="Hego",
                    lastName="Damask",
                    emailAddress="someemail@pins.gov.uk",
                    phone="12345",
                    pinsLpaCode="lpa-3",
                    startDate=None,
                    endDate=None,
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # A row that already exists but will be modified
                generate_expected_harmonised_plans_contact_row(
                    contact_id=4,
                    id="contact-4",
                    firstName="Darth",
                    lastName="Tyranus",
                    emailAddress="someemail@pins.gov.uk",
                    phone="",
                    pinsLpaCode="lpa-3",
                    startDate=None,
                    endDate=None,
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # This row will be deleted
            ],
            schema=generate_expected_harmonised_plans_contact_schema(),
        )
        mock_harmonised_case_contact_data = spark.createDataFrame(
            [
                generate_expected_harmonised_plans_case_contact_row(
                    case_contact_id=1,
                    contact_id=1,
                    casework_fact_key="a1ebf43414ba81de3371e314deab1cfd3363a9f7142dfefa301f65b35f392f05",
                    isActive="Y",
                    validTo=None,
                ),
                generate_expected_harmonised_plans_case_contact_row(
                    case_contact_id=2,
                    contact_id=4,
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                    isActive="Y",
                    validTo=None,
                ),
            ],
            schema=generate_expected_harmonised_plans_case_contact_schema(),
        )
        uncomparable_cols = ("ingestionDate", "contact_id")
        expected_harmonised_data = spark.createDataFrame(
            [
                # generate_expected_harmonised_plans_case_row(plans_case_id=1, caseId="1", isActive="Y", casework_fact_key="a1ebf43414ba81de3371e314deab1cfd3363a9f7142dfefa301f65b35f392f05"),  # Not modified so no changes
                generate_expected_harmonised_plans_contact_row(
                    contact_id=3,
                    id="contact-3",
                    firstName="Hego",
                    lastName="Damask",
                    emailAddress="someemail@pins.gov.uk",
                    phone="12345",
                    pinsLpaCode="lpa-3",
                    startDate=None,
                    endDate=None,
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                    isActive="N",
                    validTo=datetime(2025, 1, 1),
                ),  # Out of date record for caseId2
                generate_expected_harmonised_plans_contact_row(
                    contact_id=3,
                    id="contact-3",
                    firstName="Hego",
                    lastName="Damask",
                    emailAddress="someemail@pins.gov.uk",
                    phone="",
                    pinsLpaCode="lpa-3",
                    startDate=None,
                    endDate=None,
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # Updated record for caseId2
                generate_expected_harmonised_plans_contact_row(
                    contact_id=4,
                    id="contact-4",
                    firstName="Darth",
                    lastName="Tyranus",
                    emailAddress="someemail@pins.gov.uk",
                    phone="",
                    pinsLpaCode="lpa-3",
                    startDate=None,
                    endDate=None,
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                    isActive="N",
                    validTo=datetime(2025, 1, 1),
                ),  # Cannot detect deletions without needing to cross reference back with case contacts. This would be quite inefficient and potentially unreliable. For contacts, always append - never delete
                generate_expected_harmonised_plans_contact_row(
                    contact_id=4,
                    id="contact-5",
                    firstName="Darth",
                    lastName="Tenebrous",
                    emailAddress="someemail@pins.gov.uk",
                    phone="",
                    pinsLpaCode="lpa-3",
                    startDate=None,
                    endDate=None,
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # New record for case 2
                generate_expected_harmonised_plans_contact_row(
                    contact_id=5,
                    id="contact-6",
                    firstName="Darth",
                    lastName="Bane",
                    emailAddress="someemail@pins.gov.uk",
                    phone="",
                    pinsLpaCode="lpa-3",
                    startDate=None,
                    endDate=None,
                    casework_fact_key="e428c036d4d833fd671933e94f64ac33586017d885c89c5838f9e64bd683b454",
                ),  # New record from the standardised table
            ],
            schema=generate_expected_harmonised_plans_contact_schema(),
        ).drop(*uncomparable_cols)
        inst = LocalPlansCaseHarmonisationProcess(spark)
        with mock.patch.object(
            F, "current_timestamp", return_value=F.lit(MOCK_TIMESTAMP)
        ):
            data_to_write, _ = inst.process(
                source_data={
                    "sb_plans_case": mock_standardised_data,
                    "harmonised_plans_case": None,
                    "harmonised_plans_contact": mock_harmonised_data,
                    "harmonised_plans_case_contact": mock_harmonised_case_contact_data,
                    "harmonised_plans_case_lpa": None,
                    "harmonised_plans_case_inspector": None,
                    "harmonised_plans_case_case_officer": None,
                    "harmonised_plans_plan_pause": None,
                    "harmonised_plans_gateway3_submission_history": None,
                    "harmonised_casework_fact": None,
                }
            )
        actual_harmonised_data: DataFrame = data_to_write.get(
            "odw_harmonised_db.plans_contact"
        ).get("data")
        assert_dataframes_equal(
            expected_harmonised_data,
            actual_harmonised_data.drop(*uncomparable_cols),
        )
        # Check generated contact_ids are unique, and that the contact_id for the out of date row is left unchanged
        actual_ids_df = actual_harmonised_data.select("contact_id", "id", "validTo")
        actual_ids = actual_ids_df.collect()
        assert (
            len(
                [
                    x
                    for x in actual_ids
                    if (
                        x["contact_id"] == 3
                        and x["id"] == "contact-3"
                        and x["validTo"] == datetime(2025, 1, 1)
                    )
                    or (
                        x["contact_id"] == 4
                        and x["id"] == "contact-4"
                        and x["validTo"] == datetime(2025, 1, 1)
                    )  # contact-4 should not be dropped since we do not mark data that is deleted for contacts
                ]
            )
            == 2
        ), (
            f"contact_id should be left unchanged for rows that marked as out of date. \n {actual_ids_df.show(100)}"
        )
        assert len(set(actual_ids)) == 5, (
            f"Expected each contact_id to be unique, but there are some duplicates in {json.dumps([(x[0], x[1], x[2]) for x in actual_ids], indent=4, default=str)}"
        )

    def test__local_plans_case_harmonisation_process__produces_plans_case_lpa_table_when_harmonised_data_already_exists(
        self,
    ):
        """
        - Given I have two existing cases, each with one LPA assigned
        - When the standardised data
            - modifies the assigned LPA for one case
            - and introduces one new case
        - Then
            - the old LPA entry should be marked as inactive
            - the updated LPA entry should be added as a new record
            - the LPA entry for the new case should be added as a new record
        """
        spark = PytestSparkSessionUtil().get_spark_session()
        mock_standardised_data = spark.createDataFrame(
            [
                generate_standardised_row(
                    id="1", lpaId=["LPA-1"]
                ),  # A row that already exists in harmonised and has not been modified - should be dropped
                generate_standardised_row(
                    id="2", planBand=2, lpaId=["LPA-3"]
                ),  # A row that already exists in harmonised but has been modified
                generate_standardised_row(
                    id="3", lpaId=["LPA-4"]
                ),  # A new row that should be added to the harmonised table
            ],
            schema=generate_standardised_schema(),
        )
        mock_harmonised_data = spark.createDataFrame(
            [
                generate_expected_harmonised_plans_case_lpa_row(
                    case_lpa_id=1,
                    casework_fact_key="a1ebf43414ba81de3371e314deab1cfd3363a9f7142dfefa301f65b35f392f05",
                    pinsLpaCode="LPA-1",
                ),  # A row that already exists and has not been modified
                generate_expected_harmonised_plans_case_lpa_row(
                    case_lpa_id=2,
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                    pinsLpaCode="LPA-2",
                ),  # A row that already exists but has been dropped by the parent case - this should be marked as inactive
                generate_expected_harmonised_plans_case_lpa_row(
                    case_lpa_id=4,
                    casework_fact_key="EXISTING_CASEWORK_FACT_KEY",
                    pinsLpaCode="LPA-5",
                ),  # A row that already exists in harmonised and is not included in the standardised data, so should be dropped from the output
            ],
            schema=generate_expected_harmonised_plans_case_lpa_schema(),
        )
        uncomparable_cols = ("ingestionDate", "case_lpa_id")  # , "casework_fact_key")
        expected_harmonised_data = spark.createDataFrame(
            [
                # generate_expected_harmonised_plans_case_row(plans_case_id=1, caseId="1", isActive="Y", casework_fact_key="a1ebf43414ba81de3371e314deab1cfd3363a9f7142dfefa301f65b35f392f05"),  # Not modified so no changes
                generate_expected_harmonised_plans_case_lpa_row(
                    case_lpa_id=2,
                    pinsLpaCode="LPA-2",
                    isActive="N",
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                    validTo=datetime(2025, 1, 1),
                ),  # Out of date record for caseId2
                generate_expected_harmonised_plans_case_lpa_row(
                    pinsLpaCode="LPA-3",
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # Current record for caseId 2
                generate_expected_harmonised_plans_case_lpa_row(
                    pinsLpaCode="LPA-4",
                    casework_fact_key="e428c036d4d833fd671933e94f64ac33586017d885c89c5838f9e64bd683b454",
                ),  # New record from the standardised table
            ],
            schema=generate_expected_harmonised_plans_case_lpa_schema(),
        ).drop(*uncomparable_cols)
        inst = LocalPlansCaseHarmonisationProcess(spark)
        with mock.patch.object(
            F, "current_timestamp", return_value=F.lit(MOCK_TIMESTAMP)
        ):
            data_to_write, _ = inst.process(
                source_data={
                    "sb_plans_case": mock_standardised_data,
                    "harmonised_plans_case": None,
                    "harmonised_plans_contact": None,
                    "harmonised_plans_case_contact": None,
                    "harmonised_plans_case_lpa": mock_harmonised_data,
                    "harmonised_plans_case_inspector": None,
                    "harmonised_plans_case_case_officer": None,
                    "harmonised_plans_plan_pause": None,
                    "harmonised_plans_gateway3_submission_history": None,
                    "harmonised_casework_fact": None,
                }
            )
        actual_harmonised_data: DataFrame = data_to_write.get(
            "odw_harmonised_db.plans_case_lpa"
        ).get("data")
        assert_dataframes_equal(
            expected_harmonised_data,
            actual_harmonised_data.drop(*uncomparable_cols),
        )
        # Check generated case_lpa_ids are unique, and that the case_lpa_id for the out of date row is left unchanged
        actual_ids = actual_harmonised_data.select(
            "case_lpa_id", "pinsLpaCode", "validTo"
        ).collect()
        assert (
            len(
                [
                    x
                    for x in actual_ids
                    if x["case_lpa_id"] == 2
                    and x["pinsLpaCode"] == "LPA-2"
                    and x["validTo"] == datetime(2025, 1, 1)
                ]
            )
            == 1
        ), f"case_lpa_id should be left unchanged for rows that marked as out of date"
        assert len(set(actual_ids)) == 3, (
            f"Expected each case_lpa_id to be unique, but there are some duplicates in {actual_ids}"
        )

    def test__local_plans_case_harmonisation_process__produces_plans_case_inspector_table_when_harmonised_data_already_exists(
        self,
    ):
        """
        - Given I have 2 existing cases in the harmonised table
        - When I try to load standardised data that
            - Holds one unchanged case
            - One case with modified inspectors
            - One new case
        - Then
            - The old inspector records for the modified case are marked as inactive
            - New inspector entries are added for the modified case
            - New  inspector entries are added for the new case
        """
        spark = PytestSparkSessionUtil().get_spark_session()
        mock_standardised_data = spark.createDataFrame(
            [
                generate_standardised_row(
                    id="1"
                ),  # A row that already exists in harmonised and has not been modified - should be dropped
                generate_standardised_row(
                    id="2",
                    planBand=2,
                    # Gateway2Assessor is left unchanged
                    gateway3AssessorId=[
                        {
                            "entraId": "id3",
                            "appointmentDate": datetime(2026, 1, 3).isoformat(),
                            "endDate": datetime(2026, 1, 4).isoformat(),
                        },
                        {
                            "entraId": "id6",
                            "appointmentDate": datetime(2026, 1, 3).isoformat(),
                            "endDate": None,
                        },
                    ],  # One new gateway3Assessor is added
                    examiningInspectorId=[
                        {
                            "entraId": "id4",
                            "appointmentDate": datetime(2026, 1, 5).isoformat(),
                            "endDate": datetime(
                                2027, 2, 4
                            ).isoformat(),  # The existing record has its endDate adjusted
                        }
                    ],
                    qaInspectorId=[],  # qaInspectors all deleted
                ),  # A row that already exists in harmonised but has been modified
                generate_standardised_row(
                    id="3"
                ),  # A new row that should be added to the harmonised table
            ],
            schema=generate_standardised_schema(),
        )

        mock_harmonised_data = spark.createDataFrame(
            [
                # For the first case
                generate_expected_harmonised_plans_case_inspector_row(
                    case_inspector_id=1,
                    inspector_id="id1",
                    inspector_role="Gateway 2 assessor",
                    appointmentDate=datetime(2026, 1, 1),
                    endDate=datetime(2026, 1, 3),
                    casework_fact_key="a1ebf43414ba81de3371e314deab1cfd3363a9f7142dfefa301f65b35f392f05",
                ),  # A row that already exists and has not been modified
                generate_expected_harmonised_plans_case_inspector_row(
                    case_inspector_id=2,
                    inspector_id="id2",
                    inspector_role="Gateway 2 assessor",
                    appointmentDate=datetime(2026, 1, 2),
                    endDate=datetime(2026, 2, 1),
                    casework_fact_key="a1ebf43414ba81de3371e314deab1cfd3363a9f7142dfefa301f65b35f392f05",
                ),  # A row that already exists and has not been modified
                generate_expected_harmonised_plans_case_inspector_row(
                    case_inspector_id=3,
                    inspector_id="id3",
                    inspector_role="Gateway 3 assessor",
                    appointmentDate=datetime(2026, 1, 3),
                    endDate=datetime(2026, 1, 4),
                    casework_fact_key="a1ebf43414ba81de3371e314deab1cfd3363a9f7142dfefa301f65b35f392f05",
                ),  # A row that already exists and has not been modified
                generate_expected_harmonised_plans_case_inspector_row(
                    case_inspector_id=4,
                    inspector_id="id4",
                    inspector_role="Examining inspector",
                    appointmentDate=datetime(2026, 1, 5),
                    endDate=datetime(2026, 2, 4),
                    casework_fact_key="a1ebf43414ba81de3371e314deab1cfd3363a9f7142dfefa301f65b35f392f05",
                ),  # A row that already exists and has not been modified
                generate_expected_harmonised_plans_case_inspector_row(
                    case_inspector_id=5,
                    inspector_id="id5",
                    inspector_role="QA inspector",
                    appointmentDate=datetime(2026, 1, 6),
                    endDate=datetime(2026, 6, 2),
                    casework_fact_key="a1ebf43414ba81de3371e314deab1cfd3363a9f7142dfefa301f65b35f392f05",
                ),  # A row that already exists and has not been modified.
                # For the 2nd case
                generate_expected_harmonised_plans_case_inspector_row(
                    case_inspector_id=6,
                    inspector_id="id1",
                    inspector_role="Gateway 2 assessor",
                    appointmentDate=datetime(2026, 1, 1),
                    endDate=datetime(2026, 1, 3),
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # A row that already exists but has been modified
                generate_expected_harmonised_plans_case_inspector_row(
                    case_inspector_id=7,
                    inspector_id="id2",
                    inspector_role="Gateway 2 assessor",
                    appointmentDate=datetime(2026, 1, 2),
                    endDate=datetime(2026, 2, 1),
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # A row that already exists but has been modified
                generate_expected_harmonised_plans_case_inspector_row(
                    case_inspector_id=8,
                    inspector_id="id3",
                    inspector_role="Gateway 3 assessor",
                    appointmentDate=datetime(2026, 1, 3),
                    endDate=datetime(2026, 1, 4),
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # A row that already exists but has been modified
                generate_expected_harmonised_plans_case_inspector_row(
                    case_inspector_id=9,
                    inspector_id="id4",
                    inspector_role="Examining inspector",
                    appointmentDate=datetime(2026, 1, 5),
                    endDate=datetime(2026, 2, 4),
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # A row that already exists but has been modified
                generate_expected_harmonised_plans_case_inspector_row(
                    case_inspector_id=10,
                    inspector_id="id5",
                    inspector_role="QA inspector",
                    appointmentDate=datetime(2026, 1, 6),
                    endDate=datetime(2026, 6, 2),
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # A row that already exists but has been modified
                generate_expected_harmonised_plans_case_inspector_row(
                    case_inspector_id=20,
                    inspector_id="id20",
                    casework_fact_key="EXISTING_CASEWORK_FACT_KEY",
                ),  # A row that already exists and is not included in the standardised data, so should be dropped from the output
            ],
            schema=generate_expected_harmonised_plans_case_inspector_schema(),
        )
        uncomparable_cols = (
            "ingestionDate",
            "case_inspector_id",
        )  # , "casework_fact_key")
        expected_harmonised_data = spark.createDataFrame(
            [
                # generate_expected_harmonised_plans_case_row(plans_case_id=1, caseId="1", isActive="Y", casework_fact_key="a1ebf43414ba81de3371e314deab1cfd3363a9f7142dfefa301f65b35f392f05"),  # Not modified so no changes
                generate_expected_harmonised_plans_case_inspector_row(
                    case_inspector_id=9,
                    inspector_id="id4",
                    inspector_role="Examining inspector",
                    isActive="N",
                    appointmentDate=datetime(2026, 1, 5),
                    endDate=datetime(2026, 2, 4),
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                    validTo=datetime(2025, 1, 1),
                ),  # Out of date record for caseId2
                generate_expected_harmonised_plans_case_inspector_row(
                    case_inspector_id=10,
                    inspector_id="id5",
                    inspector_role="QA inspector",
                    isActive="N",
                    appointmentDate=datetime(2026, 1, 6),
                    endDate=datetime(2026, 6, 2),
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                    validTo=datetime(2025, 1, 1),
                ),  # Out of date record for caseId2
                generate_expected_harmonised_plans_case_inspector_row(
                    inspector_id="id6",
                    inspector_role="Gateway 3 assessor",
                    appointmentDate=datetime(2026, 1, 3),
                    endDate=None,
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # Current record for caseId 2
                generate_expected_harmonised_plans_case_inspector_row(
                    inspector_id="id4",
                    inspector_role="Examining inspector",
                    appointmentDate=datetime(2026, 1, 5),
                    endDate=datetime(
                        2027, 2, 4
                    ),  # The endDate has been modified, so should appear as a new entry
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # Current record for caseId 2
                generate_expected_harmonised_plans_case_inspector_row(
                    inspector_id="id1",
                    inspector_role="Gateway 2 assessor",
                    appointmentDate=datetime(2026, 1, 1),
                    endDate=datetime(2026, 1, 3),
                    casework_fact_key="e428c036d4d833fd671933e94f64ac33586017d885c89c5838f9e64bd683b454",
                ),  # New record from the standardised table
                generate_expected_harmonised_plans_case_inspector_row(
                    inspector_id="id2",
                    inspector_role="Gateway 2 assessor",
                    appointmentDate=datetime(2026, 1, 2),
                    endDate=datetime(2026, 2, 1),
                    casework_fact_key="e428c036d4d833fd671933e94f64ac33586017d885c89c5838f9e64bd683b454",
                ),  # New record from the standardised table
                generate_expected_harmonised_plans_case_inspector_row(
                    inspector_id="id3",
                    inspector_role="Gateway 3 assessor",
                    appointmentDate=datetime(2026, 1, 3),
                    endDate=datetime(2026, 1, 4),
                    casework_fact_key="e428c036d4d833fd671933e94f64ac33586017d885c89c5838f9e64bd683b454",
                ),  # New record from the standardised table
                generate_expected_harmonised_plans_case_inspector_row(
                    inspector_id="id4",
                    inspector_role="Examining inspector",
                    appointmentDate=datetime(2026, 1, 5),
                    endDate=datetime(2026, 2, 4),
                    casework_fact_key="e428c036d4d833fd671933e94f64ac33586017d885c89c5838f9e64bd683b454",
                ),  # New record from the standardised table
                generate_expected_harmonised_plans_case_inspector_row(
                    inspector_id="id5",
                    inspector_role="QA inspector",
                    appointmentDate=datetime(2026, 1, 6),
                    endDate=datetime(2026, 6, 2),
                    casework_fact_key="e428c036d4d833fd671933e94f64ac33586017d885c89c5838f9e64bd683b454",
                ),  # New record from the standardised table
            ],
            schema=generate_expected_harmonised_plans_case_inspector_schema(),
        ).drop(*uncomparable_cols)
        inst = LocalPlansCaseHarmonisationProcess(spark)
        with mock.patch.object(
            F, "current_timestamp", return_value=F.lit(MOCK_TIMESTAMP)
        ):
            data_to_write, _ = inst.process(
                source_data={
                    "sb_plans_case": mock_standardised_data,
                    "harmonised_plans_case": None,
                    "harmonised_plans_contact": None,
                    "harmonised_plans_case_contact": None,
                    "harmonised_plans_case_lpa": None,
                    "harmonised_plans_case_inspector": mock_harmonised_data,
                    "harmonised_plans_case_case_officer": None,
                    "harmonised_plans_plan_pause": None,
                    "harmonised_plans_gateway3_submission_history": None,
                    "harmonised_casework_fact": None,
                }
            )
        actual_harmonised_data: DataFrame = data_to_write.get(
            "odw_harmonised_db.plans_case_inspector"
        ).get("data")
        assert_dataframes_equal(
            expected_harmonised_data,
            actual_harmonised_data.drop(*uncomparable_cols),
        )
        # Check generated case_inspector_ids are unique, and that the case_inspector_id for the out of date row is left unchanged
        actual_ids = actual_harmonised_data.select(
            "case_inspector_id", "inspector_id", "validTo"
        ).collect()
        actual_harmonised_data.select(
            "case_inspector_id", "inspector_id", "validTo"
        ).show()
        assert (
            len(
                [
                    x
                    for x in actual_ids
                    if (
                        x["case_inspector_id"] == 9
                        and x["inspector_id"] == "id4"
                        and x["validTo"] == datetime(2025, 1, 1)
                    )
                    or (
                        x["case_inspector_id"] == 10
                        and x["inspector_id"] == "id5"
                        and x["validTo"] == datetime(2025, 1, 1)
                    )
                ]
            )
            == 2
        ), (
            f"case_inspector_id should be left unchanged for rows that marked as out of date"
        )
        assert len(set(actual_ids)) == 9, (
            f"Expected each case_inspector_id to be unique, but there are some duplicates in {actual_ids}"
        )

    def test__local_plans_case_harmonisation_process__produces_plans_case_case_officer_table_when_harmonised_data_already_exists(
        self,
    ):
        """
        - Given I have 2 existing cases in the harmonised table
        - When I try to load standardised data that
            - Holds one unchanged case
            - One modified case with a different case officer list
            - One new case
        - Then
            - The old record for the modified case officer is marked as inactive
            - New entries are added for the modified case officers
            - New entries are added for the new case
        """
        spark = PytestSparkSessionUtil().get_spark_session()
        mock_standardised_data = spark.createDataFrame(
            [
                generate_standardised_row(
                    id="1"
                ),  # A row that already exists in harmonised and has not been modified - should be dropped
                generate_standardised_row(
                    id="2",
                    caseOfficerId=[
                        "14e17eb7-c786-4b00-bae6-8b19cf15c8b9",
                        "aNewCaseOfficer",
                    ],
                ),  # A row that already exists in harmonised but has been modified
                generate_standardised_row(
                    id="3"
                ),  # A new row that should be added to the harmonised table
            ],
            schema=generate_standardised_schema(),
        )
        mock_harmonised_data = spark.createDataFrame(
            [
                generate_expected_harmonised_plans_case_case_officer_row(
                    case_case_officer_id=1,
                    caseOfficerId="14e17eb7-c786-4b00-bae6-8b19cf15c8b9",
                    casework_fact_key="a1ebf43414ba81de3371e314deab1cfd3363a9f7142dfefa301f65b35f392f05",
                ),  # A row that already exists and has not been modified
                generate_expected_harmonised_plans_case_case_officer_row(
                    case_case_officer_id=2,
                    caseOfficerId="14e17eb7-c786-4b00-bae6-8b19cf15c8b9",
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # A row that already exists and has not been modified, but is in a case that has been modified
                generate_expected_harmonised_plans_case_case_officer_row(
                    case_case_officer_id=3,
                    caseOfficerId="anIdToBeDeleted",
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # A row that already exists but has been modified
                generate_expected_harmonised_plans_case_case_officer_row(
                    case_case_officer_id=20,
                    caseOfficerId="id20",
                    casework_fact_key="EXISTING_CASEWORK_FACT_KEY",
                ),  # A row that already exists and is not included in the standardised data, so should be dropped from the output
            ],
            schema=generate_expected_harmonised_plans_case_case_officer_schema(),
        )
        uncomparable_cols = ("ingestionDate", "case_case_officer_id")
        expected_harmonised_data = spark.createDataFrame(
            [
                # generate_expected_harmonised_plans_case_row(plans_case_id=1, caseId="1", isActive="Y", casework_fact_key="a1ebf43414ba81de3371e314deab1cfd3363a9f7142dfefa301f65b35f392f05"),  # Not modified so no changes
                generate_expected_harmonised_plans_case_case_officer_row(
                    plans_case_id=3,
                    caseOfficerId="anIdToBeDeleted",
                    isActive="N",
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                    validTo=datetime(2025, 1, 1),
                ),  # Out of date record for caseId2
                generate_expected_harmonised_plans_case_case_officer_row(
                    caseOfficerId="aNewCaseOfficer",
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # Current record for caseId 2
                generate_expected_harmonised_plans_case_case_officer_row(
                    caseOfficerId="14e17eb7-c786-4b00-bae6-8b19cf15c8b9",
                    casework_fact_key="e428c036d4d833fd671933e94f64ac33586017d885c89c5838f9e64bd683b454",
                ),  # New record from the standardised table
            ],
            schema=generate_expected_harmonised_plans_case_case_officer_schema(),
        ).drop(*uncomparable_cols)
        inst = LocalPlansCaseHarmonisationProcess(spark)
        with mock.patch.object(
            F, "current_timestamp", return_value=F.lit(MOCK_TIMESTAMP)
        ):
            data_to_write, _ = inst.process(
                source_data={
                    "sb_plans_case": mock_standardised_data,
                    "harmonised_plans_case": None,
                    "harmonised_plans_contact": None,
                    "harmonised_plans_case_contact": None,
                    "harmonised_plans_case_lpa": None,
                    "harmonised_plans_case_inspector": None,
                    "harmonised_plans_case_case_officer": mock_harmonised_data,
                    "harmonised_plans_plan_pause": None,
                    "harmonised_plans_gateway3_submission_history": None,
                    "harmonised_casework_fact": None,
                }
            )
        actual_harmonised_data: DataFrame = data_to_write.get(
            "odw_harmonised_db.plans_case_case_officer"
        ).get("data")
        assert_dataframes_equal(
            expected_harmonised_data,
            actual_harmonised_data.drop(*uncomparable_cols),
        )
        # Check generated case_case_officer_ids are unique, and that the case_case_officer_id for the out of date row is left unchanged
        actual_ids = actual_harmonised_data.select(
            "case_case_officer_id", "caseOfficerId", "validTo"
        ).collect()
        assert (
            len(
                [
                    x
                    for x in actual_ids
                    if x["case_case_officer_id"] == 3
                    and x["caseOfficerId"] == "anIdToBeDeleted"
                    and x["validTo"] == datetime(2025, 1, 1)
                ]
            )
            == 1
        ), (
            "case_case_officer_id should be left unchanged for rows that marked as out of date"
        )
        assert len(set(actual_ids)) == 3, (
            f"Expected each case_case_officer_id to be unique, but there are some duplicates in {actual_ids}"
        )

    def test__local_plans_case_harmonisation_process__produces_plans_plan_pause_table_when_harmonised_data_already_exists(
        self,
    ):
        """
        - Given I have 2 existing cases in the harmonised table
        - When I try to load standardised data that
            - Holds one unchanged case
            - One modified case with modifed pauses
            - One new case
        - Then
            - The old record for the modified case is marked as inactive
            - New pause entries are added for the modified case
            - New pause entries are added for the new case
        """
        spark = PytestSparkSessionUtil().get_spark_session()
        mock_standardised_data = spark.createDataFrame(
            [
                generate_standardised_row(
                    id="1"
                ),  # A row that already exists in harmonised and has not been modified - should be dropped
                generate_standardised_row(
                    id="2",
                    planPauses=[
                        {
                            "id": 43,
                            "planPauseStartDate": datetime(
                                2026, 12, 4, 12, 48, 14, 665000
                            ).isoformat(),
                            "planPauseEndDate": datetime(
                                2026, 12, 4, 12, 48, 14, 665000
                            ).isoformat(),
                        },  # Unmodified
                        {
                            "id": 44,
                            "planPauseStartDate": datetime(
                                2026, 12, 5, 12, 48, 14, 665000
                            ).isoformat(),
                            "planPauseEndDate": datetime(
                                2026, 12, 8, 12, 48, 14, 665000
                            ).isoformat(),
                        },  # Modified,
                        # entry with id 45 has been deleted by the standardised data
                        {
                            "id": 46,
                            "planPauseStartDate": datetime(
                                2026, 12, 8, 12, 48, 14, 665000
                            ).isoformat(),
                            "planPauseEndDate": datetime(
                                2026, 12, 9, 12, 48, 14, 665000
                            ).isoformat(),
                        },  # New
                    ],
                ),  # A row that already exists in harmonised but has been modified
                generate_standardised_row(
                    id="3",
                    planPauses=[
                        {
                            "id": 47,
                            "planPauseStartDate": datetime(
                                2026, 12, 4, 12, 48, 14, 665000
                            ).isoformat(),
                            "planPauseEndDate": datetime(
                                2026, 12, 4, 12, 48, 14, 665000
                            ).isoformat(),
                        }
                    ],
                ),  # A new row that should be added to the harmonised table
            ],
            schema=generate_standardised_schema(),
        )
        mock_harmonised_data = spark.createDataFrame(
            [
                generate_expected_harmonised_plans_plan_pause_row(
                    plan_pause_id=1,
                    pause_id=42,
                    planPauseStartDate=datetime(2026, 12, 4, 12, 48, 14, 665000),
                    planPauseEndDate=datetime(2026, 12, 4, 12, 48, 14, 665000),
                    casework_fact_key="a1ebf43414ba81de3371e314deab1cfd3363a9f7142dfefa301f65b35f392f05",
                ),  # A row that already exists and has not been modified
                generate_expected_harmonised_plans_plan_pause_row(
                    plan_pause_id=2,
                    pause_id=43,
                    planPauseStartDate=datetime(2026, 12, 4, 12, 48, 14, 665000),
                    planPauseEndDate=datetime(2026, 12, 4, 12, 48, 14, 665000),
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # A row that already exists but has not been modified
                generate_expected_harmonised_plans_plan_pause_row(
                    plan_pause_id=3,
                    pause_id=44,
                    planPauseStartDate=datetime(2026, 12, 5, 12, 48, 14, 665000),
                    planPauseEndDate=datetime(2026, 12, 6, 12, 48, 14, 665000),
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # A row that already exists but has been modified
                generate_expected_harmonised_plans_plan_pause_row(
                    plan_pause_id=4,
                    pause_id=45,
                    planPauseStartDate=datetime(2026, 12, 5, 12, 48, 14, 665000),
                    planPauseEndDate=datetime(2026, 12, 6, 12, 48, 14, 665000),
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # A row that will be deleted
            ],
            schema=generate_expected_harmonised_plans_plan_pause_schema(),
        )
        uncomparable_cols = ("ingestionDate", "plan_pause_id")
        expected_harmonised_data = spark.createDataFrame(
            [
                generate_expected_harmonised_plans_plan_pause_row(
                    plan_pause_id=3,
                    pause_id=44,
                    planPauseStartDate=datetime(2026, 12, 5, 12, 48, 14, 665000),
                    planPauseEndDate=datetime(2026, 12, 6, 12, 48, 14, 665000),
                    isActive="N",
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                    validTo=datetime(2025, 1, 1),
                ),  # Out of date record for caseId2
                generate_expected_harmonised_plans_plan_pause_row(
                    plan_pause_id=4,
                    pause_id=45,
                    planPauseStartDate=datetime(2026, 12, 5, 12, 48, 14, 665000),
                    planPauseEndDate=datetime(2026, 12, 6, 12, 48, 14, 665000),
                    isActive="N",
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                    validTo=datetime(2025, 1, 1),
                ),  # Out of date record for caseId2
                generate_expected_harmonised_plans_plan_pause_row(
                    pause_id=44,
                    planPauseStartDate=datetime(2026, 12, 5, 12, 48, 14, 665000),
                    planPauseEndDate=datetime(2026, 12, 8, 12, 48, 14, 665000),
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # Current record for caseId 2
                generate_expected_harmonised_plans_plan_pause_row(
                    pause_id=46,
                    planPauseStartDate=datetime(2026, 12, 8, 12, 48, 14, 665000),
                    planPauseEndDate=datetime(2026, 12, 9, 12, 48, 14, 665000),
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # Current record for caseId 2
                generate_expected_harmonised_plans_plan_pause_row(
                    pause_id=47,
                    planPauseStartDate=datetime(2026, 12, 4, 12, 48, 14, 665000),
                    planPauseEndDate=datetime(2026, 12, 4, 12, 48, 14, 665000),
                    casework_fact_key="e428c036d4d833fd671933e94f64ac33586017d885c89c5838f9e64bd683b454",
                ),  # New record from the standardised table
            ],
            schema=generate_expected_harmonised_plans_plan_pause_schema(),
        ).drop(*uncomparable_cols)
        inst = LocalPlansCaseHarmonisationProcess(spark)
        with mock.patch.object(
            F, "current_timestamp", return_value=F.lit(MOCK_TIMESTAMP)
        ):
            data_to_write, _ = inst.process(
                source_data={
                    "sb_plans_case": mock_standardised_data,
                    "harmonised_plans_case": None,
                    "harmonised_plans_contact": None,
                    "harmonised_plans_case_contact": None,
                    "harmonised_plans_case_lpa": None,
                    "harmonised_plans_case_inspector": None,
                    "harmonised_plans_case_case_officer": None,
                    "harmonised_plans_plan_pause": mock_harmonised_data,
                    "harmonised_plans_gateway3_submission_history": None,
                    "harmonised_casework_fact": None,
                }
            )
        actual_harmonised_data: DataFrame = data_to_write.get(
            "odw_harmonised_db.plans_plan_pause"
        ).get("data")
        assert_dataframes_equal(
            expected_harmonised_data,
            actual_harmonised_data.drop(*uncomparable_cols),
        )
        # Check generated plan_pause_ids are unique, and that the plan_pause_id for the out of date row is left unchanged
        actual_ids_df = actual_harmonised_data.select(
            "plan_pause_id", "pause_id", "validTo", "casework_fact_key"
        )
        actual_ids = actual_ids_df.collect()
        assert (
            len(
                [
                    x
                    for x in actual_ids
                    if (
                        x["plan_pause_id"] == 3
                        and x["pause_id"] == "44"
                        and x["validTo"] == datetime(2025, 1, 1)
                    )
                    or (
                        x["plan_pause_id"] == 4
                        and x["pause_id"] == "45"
                        and x["validTo"] == datetime(2025, 1, 1)
                    )
                ]
            )
            == 2
        ), (
            f"plan_pause_id should be left unchanged for rows that marked as out of date\n{actual_ids_df.show(100)}"
        )
        assert len(set(actual_ids)) == 5, (
            f"Expected each plan_pause_id to be unique, but there are some duplicates in\n{actual_ids_df.show(100)}"
        )

    def test__local_plans_case_harmonisation_process__produces_plans_gateway3_submission_history_table_when_harmonised_data_already_exists(
        self,
    ):
        """
        - Given I have 2 existing cases in the harmonised table
        - When I try to load standardised data that
            - Holds one unchanged case
            - One modified case with modified gw3 submission history entries
            - One new case
        - Then
            - The old record for the modified case is marked as inactive
            - New gw3 submission entries are added for the modified case
            - New gw3 submission entries are added for the new case
        """
        spark = PytestSparkSessionUtil().get_spark_session()
        mock_standardised_data = spark.createDataFrame(
            [
                generate_standardised_row(
                    id="1",
                    gateway3Submissions=[
                        {
                            "id": "submission-1",
                            "decision": "Resubmission required",
                            "completionDate": datetime(
                                2026, 12, 3, 12, 48, 14, 665000
                            ).isoformat(),
                            "submittedDate": datetime(
                                2026, 12, 4, 12, 48, 14, 665000
                            ).isoformat(),
                        }
                    ],
                ),  # A row that already exists in harmonised and has not been modified - should be dropped
                generate_standardised_row(
                    id="2",
                    planBand=2,
                    gateway3Submissions=[
                        {
                            "id": "submission-2",
                            "decision": "Resubmission required",
                            "completionDate": datetime(
                                2026, 12, 3, 12, 48, 14, 665000
                            ).isoformat(),
                            "submittedDate": datetime(
                                2026, 12, 4, 12, 48, 14, 665000
                            ).isoformat(),
                        },  # Unmodified
                        {
                            "id": "submission-3",
                            "decision": "Resubmission required",
                            "completionDate": datetime(
                                2026, 12, 3, 12, 48, 14, 665000
                            ).isoformat(),
                            "submittedDate": datetime(
                                2026, 12, 5, 12, 48, 14, 665000
                            ).isoformat(),
                        },  # Modified
                        # submission-4 has been deleted by the standardised data
                        {
                            "id": "submission-5",
                            "decision": "Proceed to examination",
                            "completionDate": datetime(
                                2026, 12, 3, 12, 48, 14, 665000
                            ).isoformat(),
                            "submittedDate": datetime(
                                2026, 12, 4, 12, 48, 14, 665000
                            ).isoformat(),
                        },  # New
                    ],
                ),  # A row that already exists in harmonised but has been modified
                generate_standardised_row(
                    id="3",
                    gateway3Submissions=[
                        {
                            "id": "submission-6",
                            "decision": "Proceed to examination",
                            "completionDate": datetime(
                                2026, 12, 3, 12, 48, 14, 665000
                            ).isoformat(),
                            "submittedDate": datetime(
                                2026, 12, 4, 12, 48, 14, 665000
                            ).isoformat(),
                        },  # New
                    ],
                ),  # A new row that should be added to the harmonised table
            ],
            schema=generate_standardised_schema(),
        )
        mock_harmonised_data = spark.createDataFrame(
            [
                generate_expected_harmonised_plans_gateway3_submission_history_row(
                    gateway3_submission_history_id=1,
                    gateway3_submission_id="submission-1",
                    decision="Resubmission required",
                    completionDate=datetime(2026, 12, 3, 12, 48, 14, 665000),
                    zsubmittedDate=datetime(2026, 12, 4, 12, 48, 14, 665000),
                    casework_fact_key="a1ebf43414ba81de3371e314deab1cfd3363a9f7142dfefa301f65b35f392f05",
                ),  # Will not be modified
                generate_expected_harmonised_plans_gateway3_submission_history_row(
                    gateway3_submission_history_id=2,
                    gateway3_submission_id="submission-2",
                    decision="Resubmission required",
                    completionDate=datetime(2026, 12, 3, 12, 48, 14, 665000),
                    zsubmittedDate=datetime(2026, 12, 4, 12, 48, 14, 665000),
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # Will not be modified
                generate_expected_harmonised_plans_gateway3_submission_history_row(
                    gateway3_submission_history_id=3,
                    gateway3_submission_id="submission-3",
                    decision="Resubmission required",
                    completionDate=datetime(2026, 12, 3, 12, 48, 14, 665000),
                    submittedDate=datetime(2026, 12, 4, 12, 48, 14, 665000),
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # Will be modified
                generate_expected_harmonised_plans_gateway3_submission_history_row(
                    gateway3_submission_history_id=4,
                    gateway3_submission_id="submission-4",
                    decision="Resubmission required",
                    completionDate=datetime(2026, 12, 3, 12, 48, 14, 665000),
                    zsubmittedDate=datetime(2026, 12, 4, 12, 48, 14, 665000),
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # Will be deleted
                generate_expected_harmonised_plans_gateway3_submission_history_row(
                    gateway3_submission_history_id=20,
                    casework_fact_key="EXISTING_CASEWORK_FACT_KEY",
                ),  # A row that already exists and is not included in the standardised data, so should be dropped from the output
            ],
            schema=generate_expected_harmonised_plans_gateway3_submission_history_schema(),
        )
        uncomparable_cols = ("ingestionDate", "gateway3_submission_history_id")
        expected_harmonised_data = spark.createDataFrame(
            [
                generate_expected_harmonised_plans_gateway3_submission_history_row(
                    gateway3_submission_history_id=3,
                    gateway3_submission_id="submission-3",
                    decision="Resubmission required",
                    completionDate=datetime(2026, 12, 3, 12, 48, 14, 665000),
                    submittedDate=datetime(2026, 12, 4, 12, 48, 14, 665000),
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                    isActive="N",
                    validTo=datetime(2025, 1, 1),
                ),  # Out of date record for caseId2
                generate_expected_harmonised_plans_gateway3_submission_history_row(
                    gateway3_submission_history_id=4,
                    gateway3_submission_id="submission-4",
                    decision="Resubmission required",
                    completionDate=datetime(2026, 12, 3, 12, 48, 14, 665000),
                    zsubmittedDate=datetime(2026, 12, 4, 12, 48, 14, 665000),
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                    isActive="N",
                    validTo=datetime(2025, 1, 1),
                ),  # Out of date record for caseId2
                generate_expected_harmonised_plans_gateway3_submission_history_row(
                    gateway3_submission_id="submission-3",
                    decision="Resubmission required",
                    completionDate=datetime(2026, 12, 3, 12, 48, 14, 665000),
                    submittedDate=datetime(2026, 12, 5, 12, 48, 14, 665000),
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # Current record for caseId 2
                generate_expected_harmonised_plans_gateway3_submission_history_row(
                    gateway3_submission_id="submission-5",
                    decision="Proceed to examination",
                    completionDate=datetime(2026, 12, 3, 12, 48, 14, 665000),
                    submittedDate=datetime(2026, 12, 4, 12, 48, 14, 665000),
                    casework_fact_key="1eead4d39b1db0adfef37c017fbbb6aa8ed1c5ba2a014b2358df7347ebf1409a",
                ),  # New record for caseId 2
                generate_expected_harmonised_plans_gateway3_submission_history_row(
                    gateway3_submission_id="submission-6",
                    decision="Proceed to examination",
                    completionDate=datetime(2026, 12, 3, 12, 48, 14, 665000),
                    submittedDate=datetime(2026, 12, 4, 12, 48, 14, 665000),
                    casework_fact_key="e428c036d4d833fd671933e94f64ac33586017d885c89c5838f9e64bd683b454",
                ),  # New record from the standardised table
            ],
            schema=generate_expected_harmonised_plans_gateway3_submission_history_schema(),
        ).drop(*uncomparable_cols)
        inst = LocalPlansCaseHarmonisationProcess(spark)
        with mock.patch.object(
            F, "current_timestamp", return_value=F.lit(MOCK_TIMESTAMP)
        ):
            data_to_write, _ = inst.process(
                source_data={
                    "sb_plans_case": mock_standardised_data,
                    "harmonised_plans_case": None,
                    "harmonised_plans_contact": None,
                    "harmonised_plans_case_contact": None,
                    "harmonised_plans_case_lpa": None,
                    "harmonised_plans_case_inspector": None,
                    "harmonised_plans_case_case_officer": None,
                    "harmonised_plans_plan_pause": None,
                    "harmonised_plans_gateway3_submission_history": mock_harmonised_data,
                    "harmonised_casework_fact": None,
                }
            )
        actual_harmonised_data: DataFrame = data_to_write.get(
            "odw_harmonised_db.plans_gateway3_submission_history"
        ).get("data")
        assert_dataframes_equal(
            expected_harmonised_data,
            actual_harmonised_data.drop(*uncomparable_cols),
        )
        # Check generated gateway3_submission_history_ids are unique, and that the gateway3_submission_history_id for the out of date row is left unchanged
        actual_ids = actual_harmonised_data.select(
            "gateway3_submission_history_id", "gateway3_submission_id", "validTo"
        ).collect()
        assert (
            len(
                [
                    x
                    for x in actual_ids
                    if (
                        x["gateway3_submission_history_id"] == 3
                        and x["gateway3_submission_id"] == "submission-3"
                        and x["validTo"] == datetime(2025, 1, 1)
                    )
                    or (
                        x["gateway3_submission_history_id"] == 4
                        and x["gateway3_submission_id"] == "submission-4"
                        and x["validTo"] == datetime(2025, 1, 1)
                    )
                ]
            )
            == 2
        ), (
            f"gateway3_submission_history_id should be left unchanged for rows that marked as out of date"
        )
        assert len(set(actual_ids)) == 5, (
            f"Expected each gateway3_submission_history_id to be unique, but there are some duplicates in {actual_ids}"
        )

    def test__add_new_records_to_harmonised_table__syncs_schemas_when_new_column_is_added(
        self,
    ):
        spark = PytestSparkSessionUtil().get_spark_session()
        existing_harmonised_data = spark.createDataFrame(
            [
                (1, 1, "A", 2, 3, "Y", None),  # Should be dropped from the final output
                (2, 4, "B", 5, 6, "Y", None),  # Should be marked as isActive = False
                (3, 7, "C", 8, 9, "Y", None),  # Should be dropped from the final output
            ],
            StructType(
                [
                    StructField("idCol", LongType(), False),
                    StructField("a", IntegerType(), False),
                    StructField("casework_fact_key", StringType(), False),
                    StructField("b", IntegerType(), False),
                    StructField("c", IntegerType(), False),
                    StructField("isActive", StringType(), False),
                    StructField("validTo", TimestampType(), True),
                ]
            ),
        )
        new_harmonised_data = spark.createDataFrame(
            [
                (2, 4, "B", 5, 6, 18, "Y", None),  # Modified
                (4, 10, "D", 11, 12, 13, "Y", None),
                (5, 14, "E", 15, 16, 17, "Y", None),
            ],
            StructType(
                [
                    StructField("idCol", LongType(), False),
                    StructField("a", IntegerType(), False),
                    StructField("casework_fact_key", StringType(), False),
                    StructField("b", IntegerType(), False),
                    StructField("c", IntegerType(), False),
                    StructField("d", IntegerType(), True),
                    StructField("isActive", StringType(), False),
                    StructField("validTo", TimestampType(), True),
                ]
            ),
        )
        expected_synced_data = spark.createDataFrame(
            [
                (
                    2,
                    4,
                    "B",
                    5,
                    6,
                    None,
                    "N",
                    MOCK_TIMESTAMP,
                ),  # Modified row original value
                (2, 4, "B", 5, 6, 18, "Y", None),  # Modified row new value
                (4, 10, "D", 11, 12, 13, "Y", None),  # A new row
                (5, 14, "E", 15, 16, 17, "Y", None),  # A new row
            ],
            StructType(
                [
                    StructField("idCol", LongType(), False),
                    StructField("a", IntegerType(), False),
                    StructField("casework_fact_key", StringType(), False),
                    StructField("b", IntegerType(), False),
                    StructField("c", IntegerType(), False),
                    StructField("d", IntegerType(), True),
                    StructField("isActive", StringType(), False),
                    StructField("validTo", TimestampType(), True),
                ]
            ),
        )
        uncomparable_cols = ("idCol",)
        inst = LocalPlansCaseHarmonisationProcess(spark)
        with mock.patch.object(
            F, "current_timestamp", return_value=F.lit(MOCK_TIMESTAMP)
        ):
            actual_synced_data = inst._add_new_records_to_harmonised_table(
                existing_harmonised_data, new_harmonised_data, "idCol", "a"
            )
        assert_dataframes_equal(
            expected_synced_data.drop(*uncomparable_cols),
            actual_synced_data.drop(*uncomparable_cols),
        )
