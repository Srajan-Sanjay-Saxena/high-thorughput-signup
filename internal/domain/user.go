package domain

import "time"

// User is one row in the users table. UserID = HMAC(secret, googleSub), so the
// primary key alone stops the same Google account from being inserted twice.
type User struct {
	UserID    string `gorm:"primaryKey;size:64"`
	GoogleSub string `gorm:"uniqueIndex;not null"`
	Email     string `gorm:"not null"`
	Name      string

	CreatedAt time.Time
	UpdatedAt time.Time
}
