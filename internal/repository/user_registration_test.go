package repository

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"

	"scriberr/internal/models"
)

func newRegistrationTestRepository(t *testing.T) UserRepository {
	t.Helper()
	dbPath := filepath.ToSlash(filepath.Join(t.TempDir(), "registration.db"))
	db, err := gorm.Open(sqlite.Open("file:"+dbPath+"?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)"), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if sqlDB, err := db.DB(); err == nil {
			_ = sqlDB.Close()
		}
	})
	if err := db.AutoMigrate(&models.User{}, &models.RegistrationLock{}); err != nil {
		t.Fatal(err)
	}
	return NewUserRepository(db)
}

func TestCreateFirstNormalAndBoundary(t *testing.T) {
	repo := newRegistrationTestRepository(t)
	created, err := repo.CreateFirst(context.Background(), &models.User{Username: "admin", Password: "hash"})
	if err != nil || !created {
		t.Fatalf("first registration = (%v, %v), want (true, nil)", created, err)
	}
	created, err = repo.CreateFirst(context.Background(), &models.User{Username: "second", Password: "hash"})
	if err != nil || created {
		t.Fatalf("second registration = (%v, %v), want (false, nil)", created, err)
	}
	count, err := repo.Count(context.Background())
	if err != nil || count != 1 {
		t.Fatalf("user count = (%d, %v), want (1, nil)", count, err)
	}
}

func TestCreateFirstConcurrentRequestsAdmitOnlyOne(t *testing.T) {
	repo := newRegistrationTestRepository(t)
	const requests = 12
	var wg sync.WaitGroup
	results := make(chan error, requests)
	for i := 0; i < requests; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			created, err := repo.CreateFirst(context.Background(), &models.User{
				Username: fmt.Sprintf("admin-%d", index), Password: "hash",
			})
			if err != nil {
				results <- err
				return
			}
			if created {
				results <- nil
				return
			}
			results <- ErrRegistrationClosed
		}(i)
	}
	wg.Wait()
	close(results)
	created, rejected := 0, 0
	for err := range results {
		switch err {
		case nil:
			created++
		case ErrRegistrationClosed:
			rejected++
		default:
			t.Fatalf("concurrent registration returned unexpected error: %v", err)
		}
	}
	count, err := repo.Count(context.Background())
	if err != nil || created != 1 || rejected != requests-1 || count != 1 {
		t.Fatalf("created=%d rejected=%d database count=(%d, %v); want 1, %d, (1, nil)", created, rejected, count, err, requests-1)
	}
}
