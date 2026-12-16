from odw.core.etl.transformation.harmonised.harmonisation_process import (
    HarmonisationProcess,
)
from odw.core.etl.etl_result import ETLResult, ETLSuccessResult
from odw.core.io.synapse_table_data_io import SynapseTableDataIO
from odw.core.util.logging_util import LoggingUtil
from odw.core.util.util import Util
import pyspark.sql.functions as F
from pyspark.sql import DataFrame
from pyspark.errors.exceptions.captured import AnalysisException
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
from datetime import datetime
from typing import Any, Dict, Iterable, Type
from collections.abc import Callable
from functools import reduce


HARMONISED_TABLE_COLUMNS = {
    "plans_case": (
        # "plans_case_id",  # Must be generated
        "id",  # AKA caseId
        # "casework_fact_key",  # Where does this come from?
        "caseReference",
        "planTitle",
        "planType",
        "planBand",
        "intentionToCommenceDate",
        "expectedSubmissionForExaminationDate",
        "expectedPublicationDate",
        "createdDate",
        # "updatedDate",  # Where does this come from?
        "deletedDate",
        "gateway1ExpectedDate",
        "gateway1ActualDate",
        "slaSentDate",
        "slaReceivedDate",
        "dsaCurrentAndValid",
        "gateway2ExpectedDate",
        "gateway2ActualDate",
        "gateway2ReportIssuedDate",
        "reportPublishedByLpaDate",
        "workshopDocumentUploadedDate",
        "gateway3ExpectedDate",
        "gateway3ActualDate",
        "completionDate",
        "actualSubmissionForExaminationDate",
        "examinationWebsite",
        "letterSentToMHCLGDate",
        "letterIssueDate",
        "qaDate",
        "reportSentToPanelDate",
        "panelResponseToInspectorDate",
        "factCheckDateReceivedFromInspector",
        "factCheckDueDate",
        "factCheckActualDate",
        "factCheckReceivedBackFromLPADate",
        "finalReportIssueDate",
        "withdrawnDate",
        "examinationOutcome",
        "examinationOutcomeDate",
        "adoptionDate",
        "approvedForCilDate",
        "message_id",
    ),
    "plans_case_contact": (
        # "case_contact_id",  # Must be generated
        # "casework_fact_key",  # What is this?
        "contact_id",
        "message_id",
    ),
    "plans_contact": (
        # "contact_id",  # Must be generated
        "id",
        "contactRole",
        "firstName",
        "lastName",
        "emailAddress",
        "phone",
        "pinsLpaCode",
        "startDate",
        "endDate",
        "message_id",
    ),
    "plans_case_lpa": (
        "case_lpa_id",
        # "casework_fact_key",  # What is this?
        "pinsLpaCode",
        "message_id",
    ),
    "plans_case_inspector": (
        "case_inspector_id",
        # "casework_fact_key",  # What is this?
        "inspector_id",
        "inspector_role",
        "appointmentDate",
        "endDate",
        "message_id",
    ),
    "plans_case_case_officer": (
        "case_case_officer_id",
        "caseOfficerId",
        # "casework_fact_key",  # What is this?
        "message_id",
    ),
    "plans_plan_pause": (
        "plan_pause_id",
        # "casework_fact_key",  # What is this?
        "pause_id",
        "planPauseStartDate",
        "planPauseEndDate",
        "message_id",
    ),
    "plans_gateway3_submission_history": (
        "gateway3_submission_history_id",
        # "casework_fact_key",  # What is this?
        "gateway3_submission_id",
        "decision",
        "completionDate",
        "submittedDate",
        "message_id",
    ),
    "casework_fact": (
        "casework_fact_id",
        # "casework_fact_key",  # What is this?
        "updatedDate",
        "sourceUid",
        "reference",
        "caseworkType",
        "createdDate",
        "status",
        "message_id",
    ),
}


class LocalPlansCaseHarmonisationProcess(HarmonisationProcess):
    STANDARDISED_DB = "odw_standardised_db"
    STANDARDISED_TABLE = "sb_plans_case"
    HARMONISED_DB = "odw_harmonised_db"
    HARMONISED_TABLES = (
        "plans_case_contact",
        "plans_gateway3_submission_history",
        "plans_contact",
        "plans_case_lpa",
        "plans_case",
        "plans_case_case_officer",
        "plans_case_inspector",
    )

    @classmethod
    def get_name(cls) -> str:
        return "Local Plans Case Harmonisation Process"

    def _try_load_harmonised_table(self, table_name: str):
        try:
            return SynapseTableDataIO().read(
                spark=self.spark,
                database_name=self.HARMONISED_DB,
                table_name=table_name,
                file_format="delta",
            )
        except AnalysisException:
            LoggingUtil().log_info(
                f"Failed to load the harmonised table '{self.HARMONISED_DB}.{table_name}', assuming the table does not exist"
            )

    def load_data(self, **kwargs) -> Dict[str, DataFrame]:
        # Load the standardised data
        try:
            standardised_data = SynapseTableDataIO().read(
                spark=self.spark,
                database_name=self.STANDARDISED_DB,
                table_name=self.STANDARDISED_TABLE,
                file_format="delta",
            )
        except AnalysisException:
            standardised_data = None
        if not standardised_data:
            raise RuntimeError(
                f"Could not find the standardised table '{self.STANDARDISED_DB}.{self.STANDARDISED_TABLE}'"
            )
        # Load the harmonised layer
        # harmonised_data = {
        #    f"harmonised_{table_name}": self._try_load_harmonised_table(table_name)
        #    for table_name in self.HARMONISED_TABLES
        # }
        harmonised_data = {}
        return {"sb_plans_case": standardised_data} | harmonised_data

    def _harmonise_table(self, data: DataFrame) -> DataFrame:
        # Todo confirm values for these cols
        admin_cols = {
            "ODTSourceSystem": F.lit("local-plans"),
            "SourceSystemID": F.lit("1"),
            "ingestionDate": F.current_timestamp(),
            "message_id": F.col("message_id"),
            "validTo": F.lit(None).cast(TimestampType()),
            "RowID": F.lit(None).cast(StringType()),
            "isActive": F.lit("Y"),
        }
        harmonised_data = data.withColumns(admin_cols)
        return harmonised_data

    def _harmonise_plans_case(self, data: DataFrame) -> DataFrame:
        col_mapping = {
            "plans_case_id": F.col("plans_case_id").cast(IntegerType()),  # Placeholder
            "caseId": F.col("id").cast(StringType()),
            "casework_fact_id": F.col("casework_fact_id"),
            # "casework_fact_key": F.lit(None).cast(IntegerType()),  # Placeholder
            "caseReference": F.col("caseReference").cast(StringType()),
            "planTitle": F.col("planTitle").cast(StringType()),
            "planType": F.col("planType").cast(StringType()),
            "planBand": F.col("planBand").cast(IntegerType()),
            "intentionToCommenceDate": F.col("intentionToCommenceDate").cast(
                StringType()
            ),
            "expectedSubmissionForExaminationDate": F.col(
                "expectedSubmissionForExaminationDate"
            ).cast(TimestampType()),
            "expectedPublicationDate": F.col("expectedPublicationDate").cast(
                TimestampType()
            ),
            "createdDate": F.col("createdDate").cast(TimestampType()),
            "updatedDate": F.lit(None).cast(TimestampType()),  # Placeholder
            "deletedDate": F.col("deletedDate").cast(TimestampType()),
            "gateway1ExpectedDate": F.col("gateway1ExpectedDate").cast(TimestampType()),
            "gateway1ActualDate": F.col("gateway1ActualDate").cast(TimestampType()),
            "slaSentDate": F.col("slaSentDate").cast(TimestampType()),
            "slaReceivedDate": F.col("slaReceivedDate").cast(TimestampType()),
            "dsaCurrentAndValid": F.col("dsaCurrentAndValid").cast(StringType()),
            "gateway2ExpectedDate": F.col("gateway2ExpectedDate").cast(TimestampType()),
            "gateway2ActualDate": F.col("gateway2ActualDate").cast(TimestampType()),
            "gateway2ReportIssuedDate": F.col("gateway2ReportIssuedDate").cast(
                TimestampType()
            ),
            "reportPublishedByLpaDate": F.col("reportPublishedByLpaDate").cast(
                TimestampType()
            ),
            "workshopDocumentUploadedDate": F.col("workshopDocumentUploadedDate").cast(
                TimestampType()
            ),
            "gateway3ExpectedDate": F.col("gateway3ExpectedDate").cast(TimestampType()),
            "gateway3ActualDate": F.col("gateway3ActualDate").cast(TimestampType()),
            "completionDate": F.col("completionDate").cast(TimestampType()),
            "actualSubmissionForExaminationDate": F.col(
                "actualSubmissionForExaminationDate"
            ).cast(TimestampType()),
            "examinationWebsite": F.col("examinationWebsite").cast(StringType()),
            "letterSentToMHCLGDate": F.col("letterSentToMHCLGDate").cast(
                TimestampType()
            ),
            "letterIssueDate": F.col("letterIssueDate").cast(TimestampType()),
            "qaDate": F.col("qaDate").cast(TimestampType()),
            "reportSentToPanelDate": F.col("reportSentToPanelDate").cast(
                TimestampType()
            ),
            "panelResponseToInspectorDate": F.col("panelResponseToInspectorDate").cast(
                TimestampType()
            ),
            "factCheckDateReceivedFromInspector": F.col(
                "factCheckDateReceivedFromInspector"
            ).cast(TimestampType()),
            "factCheckDueDate": F.col("factCheckDueDate").cast(TimestampType()),
            "factCheckActualDate": F.col("factCheckActualDate").cast(TimestampType()),
            "factCheckReceivedBackFromLPADate": F.col(
                "factCheckReceivedBackFromLPADate"
            ).cast(TimestampType()),
            "finalReportIssueDate": F.col("finalReportIssueDate").cast(TimestampType()),
            "withdrawnDate": F.col("withdrawnDate").cast(TimestampType()),
            "examinationOutcome": F.col("examinationOutcome").cast(StringType()),
            "examinationOutcomeDate": F.col("examinationOutcomeDate").cast(
                TimestampType()
            ),
            "adoptionDate": F.col("adoptionDate").cast(TimestampType()),
            "approvedForCilDate": F.col("approvedForCilDate").cast(TimestampType()),
            "message_id": F.col("message_id").cast(StringType()),
        }
        mapped_data = data.withColumns(col_mapping).select(list(col_mapping.keys()))
        return self._harmonise_table(mapped_data)

    def _harmonise_plans_contact(self, data: DataFrame) -> DataFrame:
        contact_data = data.select(
            F.col("plans_case_id"),
            F.explode("lpaContact").alias("exploded"),
            F.col("message_id"),
        ).select("plans_case_id", "exploded.*", "message_id")
        col_mapping = {
            "plans_case_id": F.col("plans_case_id"),
            "contact_id": F.monotonically_increasing_id().cast(IntegerType()),
            "id": F.col("id").cast(StringType()),
            "contactRole": F.lit("lpa_contact"),
            "firstName": F.col("firstName").cast(StringType()),
            "lastName": F.col("lastName").cast(StringType()),
            "emailAddress": F.col("emailAddress").cast(StringType()),
            "phone": F.col("phone").cast(StringType()),
            "pinsLpaCode": F.col("pinsLpaCode").cast(StringType()),
            "startDate": F.col("startDate").cast(TimestampType()),
            "endDate": F.col("endDate").cast(TimestampType()),
            "message_id": F.col("message_id"),
        }
        harmonised_contact_data = contact_data.withColumns(col_mapping).select(
            list(col_mapping.keys())
        )
        return self._harmonise_table(harmonised_contact_data)

    def _harmonise_plans_case_lpa(self, data: DataFrame) -> DataFrame:
        harmonised_data: DataFrame = data.withColumns(
            {
                "pinsLpaCode": F.explode("lpaId"),
                "case_lpa_id": F.monotonically_increasing_id().cast(IntegerType()),
            }
        ).select("pinsLpaCode", "case_lpa_id", "message_id", "casework_fact_id")
        return self._harmonise_table(harmonised_data).drop("ODTSourceSystem")

    def _harmonise_plans_case_inspector(self, data: DataFrame) -> DataFrame:
        gateway2_assessors = data.withColumns(
            {
                "exploded": F.explode("gateway2AssessorId"),
                "inspector_role": F.lit("Gateway 2 assessor"),
            }
        )
        gateway3_assessors = data.withColumns(
            {
                "exploded": F.explode("gateway3AssessorId"),
                "inspector_role": F.lit("Gateway 3 assessor"),
            }
        )
        examining_inspectors = data.withColumns(
            {
                "exploded": F.explode("examiningInspectorId"),
                "inspector_role": F.lit("Examining inspector"),
            }
        )
        qa_inspectors = data.withColumns(
            {
                "exploded": F.explode("qaInspectorId"),
                "inspector_role": F.lit("QA inspector"),
            }
        )
        cols_to_keep = {
            "inspector_id": F.col("exploded.entraId"),
            "appointmentDate": F.col("exploded.appointmentDate").cast(TimestampType()),
            "endDate": F.col("exploded.endDate").cast(TimestampType()),
            "inspector_role": F.col("inspector_role"),
        }
        harmonised_inspector_data = [
            data.withColumns(cols_to_keep).select(
                *cols_to_keep, "message_id", "casework_fact_id"
            )
            for data in (
                gateway2_assessors,
                gateway3_assessors,
                examining_inspectors,
                qa_inspectors,
            )
        ]
        harmonised_data = reduce(
            DataFrame.unionByName, harmonised_inspector_data
        ).withColumn("case_inspector_id", F.monotonically_increasing_id())
        return self._harmonise_table(harmonised_data).drop("ODTSourceSystem")

    def _harmonise_plans_case_case_officer(self, data: DataFrame) -> DataFrame:
        exploded_case_officers = data.withColumn(
            "caseOfficerId", F.explode("caseOfficerId")
        )
        case_officers: DataFrame = exploded_case_officers.select(
            "caseOfficerId", "casework_fact_id", "message_id"
        )
        case_officers = case_officers.withColumn(
            "case_case_officer_id", F.monotonically_increasing_id()
        )
        return self._harmonise_table(case_officers).drop("ODTSourceSystem")

    def _harmonise_plans_plan_pause(self, data: DataFrame) -> DataFrame:
        col_map = {
            "casework_fact_id": F.col("casework_fact_id"),
            "plan_pause_id": F.monotonically_increasing_id().cast(IntegerType()),
            "pause_id": F.col("id"),
            "planPauseStartDate": F.col("planPauseStartDate").cast(TimestampType()),
            "planPauseEndDate": F.col("planPauseEndDate").cast(TimestampType()),
            "message_id": F.col("message_id"),
        }
        harmonised_data: DataFrame = (
            data.select(
                F.col("plans_case_id"),
                F.explode("planPauses").alias("exploded"),
                F.col("message_id"),
                F.col("casework_fact_id"),
            )
            .select("plans_case_id", "exploded.*", "message_id", "casework_fact_id")
            .withColumns(col_map)
            .select(*col_map.keys())
        )
        return self._harmonise_table(harmonised_data).drop("ODTSourceSystem")

    def _harmonise_plans_gateway3_submission_history(
        self, data: DataFrame
    ) -> DataFrame:
        harmonised_data: DataFrame = data.withColumn(
            "exploded", F.explode("gateway3Submissions")
        )
        exploded_col_map = {
            "gateway3_submission_history_id": F.monotonically_increasing_id().cast(
                IntegerType()
            ),
            "gateway3_submission_id": F.col("exploded.id"),
            "decision": F.col("exploded.decision"),
            "completionDate": F.col("exploded.completionDate").cast(TimestampType()),
            "submittedDate": F.col("exploded.submittedDate").cast(TimestampType()),
        }
        harmonised_data = harmonised_data.withColumns(exploded_col_map)
        harmonised_data = harmonised_data.select(
            *exploded_col_map.keys(),
            F.col("message_id"),
            F.col("casework_fact_id"),
        )
        return self._harmonise_table(harmonised_data).drop("ODTSourceSystem")

    def _harmonise_plans_case_contact(
        self, case_data: DataFrame, contact_data: DataFrame
    ) -> DataFrame:
        joined = case_data.join(contact_data, "plans_case_id").select(
            "plans_case_id",
            "contact_id",
            contact_data["message_id"],
            "casework_fact_id",
        )
        return self._harmonise_table(joined)

    def _harmonise_casework_fact(self, data: DataFrame):
        harmonised_data = data.withColumns(
            {
                "sourceUid": F.col("id"),
                "casework_fact_key": F.sha2(
                    F.concat(
                        F.col("id"),
                        F.lit("local-plan"),
                    ),
                    256,
                ),
                "reference": F.col("caseReference"),
                "caseworkType": F.lit("local-plan"),
                "status": F.lit(None).cast(StringType()),
                "createdDate": F.col("createdDate").cast(TimestampType()),
            }
        ).select(
            "casework_fact_id",
            "casework_fact_key",
            "sourceUid",
            "reference",
            "caseworkType",
            "createdDate",
            "status",
            "message_id",
        )
        return self._harmonise_table(harmonised_data).drop("SourceSystemID")

    def _enrich_with_casework_fact(self, data: DataFrame, casework_fact: DataFrame):
        return data.join(
            casework_fact.select("casework_fact_id", "casework_fact_key"),
            "casework_fact_id",
            "left",
        ).drop("casework_fact_id")

    def _harmonise(self, data: DataFrame, table_name: str):
        table_specific_harmonisations: Dict[str, Callable[[DataFrame], DataFrame]] = {
            "plans_case": self._harmonise_plans_case,
            "plans_contact": self._harmonise_plans_contact,
            "plans_case_lpa": self._harmonise_plans_case_lpa,
            "plans_case_case_officer": self._harmonise_plans_case_case_officer,
            "casework_fact": self._harmonise_casework_fact,
            "plans_plan_pause": self._harmonise_plans_plan_pause,
            "plans_gateway3_submission_history": self._harmonise_plans_gateway3_submission_history,
            "plans_case_inspector": self._harmonise_plans_case_inspector,
        }
        if table_name not in table_specific_harmonisations:
            return data
        return table_specific_harmonisations.get(table_name)(data)

    def process(self, source_data: dict[str, Any], **kwargs):
        start_exec_time = datetime.now()
        # Load parameters
        standardised_data: DataFrame = source_data.get("sb_plans_case", None)
        if not standardised_data:
            raise RuntimeError(
                "Standardised local plans case data was not loaded by load_data"
            )
        # Generate base tables
        standardised_data_with_plan_case_id = standardised_data.withColumns(
            {
                "plans_case_id": F.monotonically_increasing_id().cast(IntegerType()),
                "casework_fact_id": F.monotonically_increasing_id().cast(IntegerType()),
            }
        )
        harmonised_tables: Dict[str, DataFrame] = {
            table_name: self._harmonise(standardised_data_with_plan_case_id, table_name)
            for table_name, _ in HARMONISED_TABLE_COLUMNS.items()
        }
        # Create relation tables
        harmonised_tables["plans_case_contact"] = self._harmonise_plans_case_contact(
            harmonised_tables["plans_case"], harmonised_tables["plans_contact"]
        )
        # Drop any additional columns that were needed for processing but should not be included in the saved table
        harmonised_tables["plans_contact"] = harmonised_tables["plans_contact"].drop(
            "plans_case_id"
        )
        # Link each table to casework_fact
        tables_with_casework_fact_ref = (
            "plans_case",
            "plans_case_contact",
            "plans_case_lpa",
            "plans_case_case_officer",
            "plans_plan_pause",
            "plans_gateway3_submission_history",
            "plans_case_inspector",
        )
        for table_name in tables_with_casework_fact_ref:
            harmonised_tables[table_name] = self._enrich_with_casework_fact(
                harmonised_tables[table_name], harmonised_tables["casework_fact"]
            )
        # Need to map id to caseId
        data_to_write = {
            f"{self.HARMONISED_DB}.{table_name}": {
                "data": new_data,
                "storage_kind": "ADLSG2-Delta",
                "database_name": "odw_harmonised_db",
                "table_name": table_name,
                "storage_endpoint": Util.get_storage_account(),
                "container_name": "odw-harmonised",
                "blob_path": table_name,
            }
            for table_name, new_data in harmonised_tables.items()
        }
        insert_count = sum(new_data.count() for new_data in harmonised_tables.values())
        end_exec_time = datetime.now()
        return data_to_write, ETLSuccessResult(
            metadata=ETLResult.ETLResultMetadata(
                start_execution_time=start_exec_time,
                end_execution_time=end_exec_time,
                table_name=",".join(data_to_write.keys()),
                insert_count=insert_count,
                update_count=0,
                delete_count=0,
                activity_type=self.__class__.__name__,
                duration_seconds=(end_exec_time - start_exec_time).total_seconds(),
            )
        )
