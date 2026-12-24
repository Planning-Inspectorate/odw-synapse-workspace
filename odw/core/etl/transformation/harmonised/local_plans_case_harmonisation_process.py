from odw.core.etl.transformation.harmonised.harmonisation_process import (
    HarmonisationProcess,
)
from odw.core.etl.etl_result import ETLResult, ETLSuccessResult
from odw.core.io.synapse_table_data_io import SynapseTableDataIO
from odw.core.util.logging_util import LoggingUtil
from odw.core.util.util import Util
import pyspark.sql.functions as F
from pyspark.sql import Window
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
from typing import Any, Dict, Iterable
from collections.abc import Callable
from functools import reduce
from odw.core.util.util import Util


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
        "plans_plan_pause",
        "casework_fact",
    )
    _TABLE_PREFIX = ""  # This exists solely to allow integration tests to patch where data is read from/written to, to allow parallel test execution

    @classmethod
    def get_name(cls) -> str:
        return "Local Plans Case Harmonisation Process"

    def _try_load_harmonised_table(self, table_name: str):
        try:
            return SynapseTableDataIO().read(
                spark=self.spark,
                database_name=self.HARMONISED_DB,
                table_name=f"{self._TABLE_PREFIX}{table_name}",
                file_format="delta",
            )
        except AnalysisException as e:
            LoggingUtil().log_info(
                f"Failed to load the harmonised table '{self.HARMONISED_DB}.{table_name}', assuming the table does not exist"
            )

    def _filter_new_standardised_data(
        self, standardised_data: DataFrame, all_harmonised_data: Iterable[DataFrame]
    ) -> DataFrame:
        harmonised_data_with_entries = [
            data.select("message_id")
            for data in all_harmonised_data
            if data and "message_id" in data.columns
        ]
        if not harmonised_data_with_entries:
            return standardised_data
        existing_harmonised_message_ids = reduce(
            DataFrame.unionByName,
            harmonised_data_with_entries,
        ).distinct()
        return standardised_data.join(
            existing_harmonised_message_ids,
            standardised_data["message_id"]
            == existing_harmonised_message_ids["message_id"],
            how="left_anti",
        )

    def load_data(self, **kwargs) -> Dict[str, DataFrame]:
        # Load the harmonised layer
        harmonised_data = {
            f"harmonised_{table_name}": self._try_load_harmonised_table(table_name)
            for table_name in self.HARMONISED_TABLES
        }
        casework_fact = harmonised_data.get("harmonised_casework_fact", None)
        if casework_fact:
            # Only select relevant casework fact entries
            harmonised_data["harmonised_casework_fact"] = casework_fact.filter(
                F.col("caseworkType") == "local-plan"
            )
        # Load the standardised data
        try:
            standardised_data = SynapseTableDataIO().read(
                spark=self.spark,
                database_name=self.STANDARDISED_DB,
                table_name=f"{self._TABLE_PREFIX}{self.STANDARDISED_TABLE}",
                file_format="delta",
            )
        except AnalysisException:
            standardised_data = None
        if not standardised_data:
            raise RuntimeError(
                f"Could not find the standardised table '{self.STANDARDISED_DB}.{self.STANDARDISED_TABLE}'"
            )
        new_standardised_data = self._filter_new_standardised_data(
            standardised_data, harmonised_data.values()
        )
        return {"sb_plans_case": new_standardised_data} | harmonised_data

    def _harmonise_table(self, data: DataFrame) -> DataFrame:
        # Todo confirm values for these cols
        admin_cols = {
            "ODTSourceSystem": F.lit("plans"),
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
            "plans_case_id": F.col("plans_case_id"),  # Placeholder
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
        # TODO need to update this to handle data from caseProgrammeOfficer, currently this is not sent by local plans
        contact_data = data.select(
            F.col("plans_case_id"),
            F.explode("lpaContact").alias("exploded"),
            F.col("message_id"),
        ).select("plans_case_id", "exploded.*", "message_id")
        col_mapping = {
            "plans_case_id": F.col("plans_case_id"),
            "contact_id": F.monotonically_increasing_id(),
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
                "case_lpa_id": F.monotonically_increasing_id(),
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
            "casework_fact_id": F.col("casework_fact_id"),
        }
        harmonised_inspector_data = [
            data.withColumns(cols_to_keep).select(*cols_to_keep, "message_id")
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
        harmonised_data = harmonised_data.dropDuplicates(list(cols_to_keep.keys()))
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
            "plan_pause_id": F.monotonically_increasing_id(),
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
            "gateway3_submission_history_id": F.monotonically_increasing_id(),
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
        harmonised = self._harmonise_table(joined)
        harmonised = harmonised.withColumn(
            "case_contact_id", F.monotonically_increasing_id()
        )
        return harmonised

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
                "updatedDate": F.lit(None).cast(TimestampType()),
            }
        ).select(
            "casework_fact_id",
            "casework_fact_key",
            "updatedDate",
            "sourceUid",
            "reference",
            "caseworkType",
            "createdDate",
            "status",
            "message_id",
        )
        harmonised_data = self._harmonise_table(harmonised_data)
        harmonised_data = harmonised_data.drop("SourceSystemID").drop("message_id")
        # Other ODW processeses have already written to this table, which create columns in title case
        harmonised_data = harmonised_data.withColumnRenamed(
            "isActive", "IsActive"
        ).withColumnRenamed("validTo", "ValidTo")
        return harmonised_data

    def _enrich_with_casework_fact(self, data: DataFrame, casework_fact: DataFrame):
        return data.join(
            casework_fact.select("casework_fact_id", "casework_fact_key"),
            "casework_fact_id",
            "left",
        ).drop("casework_fact_id")

    def _harmonise(self, data: DataFrame, table_name: str):
        def _return_blank(data: DataFrame):
            """
            Return a blank value for cases where the harmonisation is done outside of the _harmonise method
            """
            return None

        table_specific_harmonisations: Dict[str, Callable[[DataFrame], DataFrame]] = {
            "plans_case": self._harmonise_plans_case,
            "plans_contact": self._harmonise_plans_contact,
            "plans_case_lpa": self._harmonise_plans_case_lpa,
            "plans_case_case_officer": self._harmonise_plans_case_case_officer,
            "casework_fact": self._harmonise_casework_fact,
            "plans_plan_pause": self._harmonise_plans_plan_pause,
            "plans_gateway3_submission_history": self._harmonise_plans_gateway3_submission_history,
            "plans_case_inspector": self._harmonise_plans_case_inspector,
            "plans_case_contact": _return_blank,  # This table is produced after the plans_case and plans_contact tables are created
        }
        if table_name not in table_specific_harmonisations:
            raise KeyError(
                f"Attempted to harmonise an unknown table '{table_name}' from Local Plans"
            )
        return table_specific_harmonisations.get(table_name)(data)

    def _add_new_records_to_harmonised_table(
        self,
        existing_data: DataFrame | None,
        new_data: DataFrame,
        odw_id_col: str,
        local_plans_id_col: str,
    ):
        if not existing_data:
            cols_to_add = {
                "_delta_update_indicator": F.lit("create"),
            }
            if odw_id_col != "casework_fact_id":
                cols_to_add[odw_id_col] = F.monotonically_increasing_id()
            return new_data.withColumns(cols_to_add)
        freshness_col = "isOldData"
        admin_cols = (
            # ODW metadata cols
            "ODTSourceSystem",
            "SourceSystemID",
            "ingestionDate",
            "message_id",  # commented out
            "validTo",
            "RowID",
            "isActive",
            freshness_col,
            odw_id_col,
        )
        # Add a metadata col to mark new and old records
        active_existing_data = existing_data.withColumn(freshness_col, F.lit(True))
        new_data_enriched = new_data.withColumn(freshness_col, F.lit(False))
        # Need to sync the schemas - TODO
        # Combine the data
        combined_data = active_existing_data.unionByName(
            new_data_enriched, allowMissingColumns=True
        )
        # Set the odw primary key column for the new records
        if odw_id_col != "casework_fact_id":
            combined_data = combined_data.withColumn(
                odw_id_col,
                F.when(F.col(freshness_col), F.col(odw_id_col)).otherwise(
                    F.monotonically_increasing_id()
                ),
            )
        else:
            combined_data_rdd = combined_data.rdd.zipWithIndex().map(
                lambda row_idx: (*row_idx[0], row_idx[1] + 1)
            )
            combined_data_schema = combined_data.schema.add(
                StructField("_new_casework_fact_id", IntegerType(), nullable=False)
            )
            combined_data = self.spark.createDataFrame(
                combined_data_rdd, schema=combined_data_schema
            )
            combined_data = combined_data.withColumn(
                odw_id_col,
                F.when(F.col(freshness_col), F.col(odw_id_col)).otherwise(
                    F.col("_new_casework_fact_id")
                ),
            ).drop("_new_casework_fact_id")
        # Select only the active records - these records may need to be updated and marked as inactive
        combined_data = combined_data.filter(F.col("isActive") == "Y")
        non_admin_cols = set(combined_data.schema.names).difference(admin_cols)
        # combined_data = combined_data.dropDuplicates(list(non_admin_cols))
        if "casework_fact_key" in combined_data.columns:
            # Drop all old data rows whose casework_fact_key does not occur in the new data
            partition_cols = [
                "casework_fact_key"
            ]  # + (["message_id"] if "message_id" in combined_data.columns else [])
            casework_fact_key_counter = Window.partitionBy(partition_cols)
            combined_data = combined_data.withColumn(
                "_casework_fact_key_count_in_new_data",
                F.count(F.when(~F.col("isOldData"), 1)).over(casework_fact_key_counter),
            )
            # primary_key_counter = Window.partitionBy("casework_fact_key", local_plans_id_col)
            # combined_data = combined_data.withColumn(
            #    "_primary_key_occurrences_for_casework_fact_key_in_new_data",
            #    F.count(F.when(~F.col("isOldData"), 1)).over(primary_key_counter)
            # )#.drop("_primary_key_occurrences_for_casework_fact_key_in_new_data")
            # print("combined_data")
            # combined_data.show()
            combined_data = combined_data.filter(
                F.col("_casework_fact_key_count_in_new_data") > 0
            ).drop("_casework_fact_key_count_in_new_data")
        # Deduplicate by relevant fields
        w = Window.partitionBy(*non_admin_cols)
        combined_data = (
            combined_data.withColumn("_count", F.count("*").over(w))
            .filter(F.col("_count") == 1)
            .drop("_count")
        )
        # Drop all old records that have no new entry updating the value
        # Mark old rows as inactive whenever their primary key appears as a new row
        combined_data = combined_data.withColumns(
            {
                "isActive": F.when(F.col(freshness_col), F.lit("N")).otherwise(
                    F.lit("Y")
                ),
                "validTo": F.when(
                    F.col(freshness_col), F.current_timestamp()
                ).otherwise(F.col("validTo")),
                "_delta_update_indicator": F.when(
                    F.col(freshness_col), F.lit("update")
                ).otherwise(F.lit("create")),
            }
        )
        combined_data = combined_data.drop(freshness_col)
        return combined_data

    def _sync_active_contacts_with_case_contacts(
        self, harmonised_contacts: DataFrame, harmonised_case_contacts: DataFrame
    ):
        inactive_case_contacts = harmonised_case_contacts.filter(
            F.col("isActive") == "N"
        ).select(
            F.col("contact_id").alias("contact_id_case"),
            F.col("isActive").alias("isActive_case"),
            F.col("validTo").alias("validTo_case"),
        )
        inactive_case_contacts = inactive_case_contacts.groupBy("contact_id_case").agg(
            F.max_by("isActive_case", "validTo_case").alias("isActive_case"),
            F.max("validTo_case").alias("validTo_case"),
        )
        inactive_case_contacts = inactive_case_contacts.dropDuplicates()
        harmonised_contacts_joined = harmonised_contacts.join(
            inactive_case_contacts,
            F.col("contact_id") == F.col("contact_id_case"),
            how="left",
        )
        harmonised_contacts_joined = harmonised_contacts_joined.withColumns(
            {
                "isActive": F.when(
                    F.col("isActive_case").isNotNull(), F.col("isActive_case")
                ).otherwise(F.col("isActive")),
                "validTo": F.when(
                    F.col("validTo_case").isNotNull(), F.col("validTo_case")
                ).otherwise(F.col("validTo")),
            }
        )
        harmonised_contacts_joined = harmonised_contacts_joined.drop(
            *inactive_case_contacts.columns
        )
        harmonised_contacts_joined = harmonised_contacts_joined.dropDuplicates()
        count_before = harmonised_contacts.count()
        count_after = harmonised_contacts_joined.count()
        if count_before != count_after:
            # Guard to ensure data corruption. In practice this should never be reached, and if it is ever reached it is due to an issue upstream in the contacts or case_contacts table
            LoggingUtil().log_info(
                "Count before calling _sync_active_contacts_with_case_contacts"
            )
            Util.display_dataframe(harmonised_contacts)
            LoggingUtil().log_info(
                "Coun after calling _sync_active_contacts_with_case_contacts"
            )
            Util.display_dataframe(harmonised_contacts_joined)
            raise RuntimeError(
                f"When cross referencing the contact data with case contacts, extra contacts were generated. There were {count_before} contacts before syncing, but {count_after} contacts after syncing. Please review"
            )
        return harmonised_contacts_joined

    def process(self, source_data: dict[str, Any], **kwargs):
        start_exec_time = datetime.now()
        # Load parameters
        standardised_data: DataFrame = source_data.get("sb_plans_case", None)
        if not standardised_data:
            raise RuntimeError(
                "Standardised local plans case data was not loaded by load_data"
            )
        # Generate base tables. Note casework_fact already exists and is defined as an integer, so cannot use monotonically_increasing_id to generate an id
        standardised_data_with_plan_case_id = standardised_data.withColumns(
            {
                "plans_case_id": F.monotonically_increasing_id(),
            }
        )
        standardised_data_with_plan_case_id_rdd = (
            standardised_data_with_plan_case_id.rdd.zipWithIndex().map(
                lambda row_idx: (*row_idx[0], row_idx[1] + 1)
            )
        )
        standardised_data_with_plan_case_id_schema = (
            standardised_data_with_plan_case_id.schema.add(
                StructField("casework_fact_id", IntegerType(), nullable=False)
            )
        )
        standardised_data_with_plan_case_id = self.spark.createDataFrame(
            standardised_data_with_plan_case_id_rdd,
            schema=standardised_data_with_plan_case_id_schema,
        )
        harmonised_tables: Dict[str, DataFrame] = {
            table_name: self._harmonise(standardised_data_with_plan_case_id, table_name)
            for table_name in self.HARMONISED_TABLES
        }
        # Create relation tables
        harmonised_tables["plans_case_contact"] = self._harmonise_plans_case_contact(
            harmonised_tables["plans_case"], harmonised_tables["plans_contact"]
        )
        # Drop any additional columns that were needed for processing but should not be included in the saved table
        harmonised_tables["plans_contact"] = harmonised_tables["plans_contact"].drop(
            "plans_case_id"
        )
        harmonised_tables["plans_case_contact"] = harmonised_tables[
            "plans_case_contact"
        ].drop("plans_case_id")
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
        # Layer new data onto old data
        table_odw_id_cols = {
            "plans_case": "plans_case_id",
            "plans_contact": "contact_id",
            "plans_case_contact": "case_contact_id",
            "plans_case_lpa": "case_lpa_id",
            "plans_case_case_officer": "case_case_officer_id",
            "plans_plan_pause": "plan_pause_id",
            "plans_gateway3_submission_history": "gateway3_submission_history_id",
            "plans_case_inspector": "case_inspector_id",
            "casework_fact": "casework_fact_id",
        }
        local_plans_id_cols = {
            "plans_case": "caseId",
            "plans_contact": "id",
            "plans_case_contact": "contact_id",
            "plans_case_lpa": "pinsLpaCode",
            "plans_case_case_officer": "caseOfficerId",
            "plans_plan_pause": "pause_id",
            "plans_gateway3_submission_history": "gateway3_submission_id",
            "plans_case_inspector": "inspector_id",
            "casework_fact": "casework_fact_key",
        }
        for table_name in self.HARMONISED_TABLES:
            odw_id_col = table_odw_id_cols.get(table_name)
            lp_id_col = local_plans_id_cols.get(table_name)
            if f"harmonised_{table_name}" not in source_data:
                raise RuntimeError(
                    f"The data read by load_data does not have a 'harmonised_{table_name}' entry. Available data is {list(source_data.keys())}"
                )
            existing_harmonised_data = source_data.get(f"harmonised_{table_name}", None)
            new_harmonised_data = harmonised_tables.get(table_name, None)
            if not new_harmonised_data:
                raise RuntimeError(
                    f"Attempted to run _add_new_records_to_harmonised_table but the new harmonised records were missing for '{table_name}'"
                )
            harmonised_tables[table_name] = self._add_new_records_to_harmonised_table(
                existing_harmonised_data,
                new_harmonised_data,
                odw_id_col,
                lp_id_col,
            )
        # Run an additional pass to ensure contacts with no more active case contacts are set as inactive
        # TODO delete this, message_id means elements do not get deleted
        harmonised_tables["plans_contact"] = (
            self._sync_active_contacts_with_case_contacts(
                harmonised_tables["plans_contact"],
                harmonised_tables["plans_case_contact"],
            )
        )
        # Need to map id to caseId
        data_to_write = {
            f"{self.HARMONISED_DB}.{table_name}": {
                "data": new_data,
                "storage_kind": "ADLSG2-Delta",
                "database_name": "odw_harmonised_db",
                "table_name": f"{self._TABLE_PREFIX}{table_name}",
                "storage_endpoint": Util.get_storage_account(),
                "container_name": "odw-harmonised",
                "blob_path": f"{self._TABLE_PREFIX}{table_name}",
                "merge_keys": [table_odw_id_cols.get(table_name)],
                "update_key_col": "_delta_update_indicator",
                "columns_to_update": [
                    x for x in new_data.columns if x != "_delta_update_indicator"
                ],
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
