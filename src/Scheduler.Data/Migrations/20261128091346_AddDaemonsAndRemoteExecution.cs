using System;
using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace Scheduler.Data.Migrations
{
    /// <inheritdoc />
    public partial class AddDaemonsAndRemoteExecution : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.AddColumn<Guid>(
                name: "TargetDaemonId",
                table: "Jobs",
                type: "TEXT",
                nullable: true);

            migrationBuilder.AddColumn<Guid>(
                name: "ExecutedOnDaemonId",
                table: "JobRuns",
                type: "TEXT",
                nullable: true);

            migrationBuilder.CreateTable(
                name: "Daemons",
                columns: table => new
                {
                    Id = table.Column<Guid>(type: "TEXT", nullable: false),
                    Name = table.Column<string>(type: "TEXT", maxLength: 100, nullable: false),
                    TokenHash = table.Column<string>(type: "TEXT", maxLength: 128, nullable: false),
                    CreatedAt = table.Column<DateTime>(type: "TEXT", nullable: false),
                    LastSeenAt = table.Column<DateTime>(type: "TEXT", nullable: false),
                    AgentInfo = table.Column<string>(type: "TEXT", maxLength: 200, nullable: true)
                },
                constraints: table =>
                {
                    table.PrimaryKey("PK_Daemons", x => x.Id);
                });

            migrationBuilder.CreateIndex(
                name: "IX_Jobs_TargetDaemonId",
                table: "Jobs",
                column: "TargetDaemonId");

            migrationBuilder.CreateIndex(
                name: "IX_JobRuns_ExecutedOnDaemonId",
                table: "JobRuns",
                column: "ExecutedOnDaemonId");

            migrationBuilder.CreateIndex(
                name: "IX_Daemons_Name",
                table: "Daemons",
                column: "Name",
                unique: true);

            migrationBuilder.CreateIndex(
                name: "IX_Daemons_TokenHash",
                table: "Daemons",
                column: "TokenHash",
                unique: true);

            migrationBuilder.AddForeignKey(
                name: "FK_Jobs_Daemons_TargetDaemonId",
                table: "Jobs",
                column: "TargetDaemonId",
                principalTable: "Daemons",
                principalColumn: "Id",
                onDelete: ReferentialAction.SetNull);
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.DropForeignKey(
                name: "FK_Jobs_Daemons_TargetDaemonId",
                table: "Jobs");

            migrationBuilder.DropTable(
                name: "Daemons");

            migrationBuilder.DropIndex(
                name: "IX_Jobs_TargetDaemonId",
                table: "Jobs");

            migrationBuilder.DropIndex(
                name: "IX_JobRuns_ExecutedOnDaemonId",
                table: "JobRuns");

            migrationBuilder.DropColumn(
                name: "TargetDaemonId",
                table: "Jobs");

            migrationBuilder.DropColumn(
                name: "ExecutedOnDaemonId",
                table: "JobRuns");
        }
    }
}
