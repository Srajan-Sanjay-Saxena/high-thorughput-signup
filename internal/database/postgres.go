// Package database opens one GORM connection pool per Postgres shard.
package database

import (
	"log"
	"os"
	"time"

	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"high-throughput-signup/internal/domain"
)

// Open connects to one shard with a fixed-size pool.
func Open(dsn string, poolSize int) (*gorm.DB, error) {
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{
		SkipDefaultTransaction: true, // one INSERT is already atomic: no extra BEGIN/COMMIT
		PrepareStmt:            true,
		Logger: logger.New(log.New(os.Stdout, "", log.LstdFlags), logger.Config{
			SlowThreshold:        200 * time.Millisecond,
			LogLevel:             logger.Warn,
			ParameterizedQueries: true, // log SQL without values: no emails/names in logs
		}),
	})
	if err != nil {
		return nil, err
	}

	sqlDB, err := db.DB()
	if err != nil {
		return nil, err
	}
	sqlDB.SetMaxOpenConns(poolSize)
	sqlDB.SetMaxIdleConns(poolSize) // keep all open: no reconnecting mid-burst
	sqlDB.SetConnMaxLifetime(6 * time.Hour)
	sqlDB.SetConnMaxIdleTime(30 * time.Minute)

	return db, nil
}

// DBHandler groups schema operations.
type DBHandler struct{}

// MigrateUser creates/updates the users table on one shard.
// Run it against every shard. In production this belongs to a controlled
// deploy step, not to every instance at startup.
func (h *DBHandler) MigrateUser(db *gorm.DB) error {
	return db.AutoMigrate(&domain.User{})
}
