package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"cloud.google.com/go/firestore"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
)

func main() {
	log.SetFlags(0)

	envProj := os.Getenv("GOOGLE_CLOUD_PROJECT")
	defaultProj := envProj
	if defaultProj == "" {
		defaultProj = "aithelitegen2"
	}
	projectID := flag.String("project", defaultProj, "GCP project ID (or set GOOGLE_CLOUD_PROJECT)")
	dryRun := flag.Bool("dry-run", false, "If set, do not delete source documents (copy only)")
	timeout := flag.Duration("timeout", 5*time.Minute, "Operation timeout")
	flag.Parse()

	if flag.NArg() != 2 {
		log.Fatalf("usage: %s [flags] <sourceDocumentPath> <destinationCollectionPath>\nExample: %s projects/myproj/databases/(default)/documents/foo/bar destinationCollection\nOr simply: %s foo/bar destinationCollection", os.Args[0], os.Args[0], os.Args[0])
	}
	srcPath := flag.Arg(0)
	dstCollPath := flag.Arg(1)

	if *projectID == "" {
		log.Fatal("project ID must be provided via -project or GOOGLE_CLOUD_PROJECT environment variable")
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	// Use explicit credentials file for authentication.
	credPath := `C:\Users\pete\.firebase\aithelitegen2-firebase-adminsdk-fbsvc-16b58de985.json`
	if _, err := os.Stat(credPath); err != nil {
		if os.IsNotExist(err) {
			log.Fatalf("credentials file not found: %s", credPath)
		}
		log.Fatalf("failed to stat credentials file %s: %v", credPath, err)
	}

	client, err := firestore.NewClient(ctx, *projectID, option.WithCredentialsFile(credPath))
	if err != nil {
		log.Fatalf("failed to create firestore client: %v", err)
	}
	defer client.Close()

	srcDoc := client.Doc(srcPath)
	dstColl := client.Collection(dstCollPath)
	if srcDoc == nil {
		log.Fatalf("invalid source document reference for path: %s", srcPath)
	}
	if dstColl == nil {
		log.Fatalf("invalid destination collection reference for path: %s", dstCollPath)
	}
	dstDoc := dstColl.Doc(srcDoc.ID)

	// Verify the source document exists before attempting copy/delete.
	if snap, err := srcDoc.Get(ctx); err != nil {
		log.Fatalf("failed to get source document %s: %v", srcPath, err)
	} else if !snap.Exists() {
		log.Fatalf("source document does not exist: %s", srcPath)
	}

	fmt.Printf("Copying document %q -> %s/%s\n", srcPath, dstCollPath, srcDoc.ID)
	if err := copyDocumentRecursive(ctx, srcDoc, dstDoc); err != nil {
		log.Fatalf("copy failed: %v", err)
	}
	fmt.Println("Copy complete.")

	if *dryRun {
		fmt.Println("Dry-run enabled; skipping deletion of source document.")
		return
	}

	fmt.Printf("Deleting source document %q and its subcollections...\n", srcPath)
	if err := deleteDocumentRecursive(ctx, srcDoc); err != nil {
		log.Fatalf("delete failed: %v", err)
	}
	fmt.Println("Delete complete.")
}

// copyDocumentRecursive copies a document and all subcollection documents recursively.
func copyDocumentRecursive(ctx context.Context, src, dst *firestore.DocumentRef) error {
	if src == nil {
		return fmt.Errorf("nil source document reference")
	}
	if dst == nil {
		return fmt.Errorf("nil destination document reference")
	}
	// Get source document data
	snap, err := src.Get(ctx)
	if err != nil {
		return fmt.Errorf("get source doc %s: %w", src.Path, err)
	}
	if !snap.Exists() {
		return fmt.Errorf("source document does not exist: %s", src.Path)
	}

	// Write to destination
	if _, err := dst.Set(ctx, snap.Data()); err != nil {
		return fmt.Errorf("set destination doc %s: %w", dst.Path, err)
	}

	// Iterate subcollections
	colIter := src.Collections(ctx)
	for {
		colRef, err := colIter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return fmt.Errorf("iterating collections of %s: %w", src.Path, err)
		}

		dstSubCol := dst.Collection(colRef.ID)
		// Iterate documents in this subcollection
		docIter := colRef.Documents(ctx)
		for {
			childSnap, err := docIter.Next()
			if err == iterator.Done {
				break
			}
			if err != nil {
				return fmt.Errorf("iterating docs in collection %s: %w", colRef.Path, err)
			}
			srcChild := childSnap.Ref
			dstChild := dstSubCol.Doc(srcChild.ID)
			if err := copyDocumentRecursive(ctx, srcChild, dstChild); err != nil {
				return err
			}
		}
	}

	return nil
}

// deleteDocumentRecursive deletes a document and all documents in its subcollections recursively.
func deleteDocumentRecursive(ctx context.Context, doc *firestore.DocumentRef) error {
	if doc == nil {
		return fmt.Errorf("nil document reference")
	}
	// Delete subcollections first
	colIter := doc.Collections(ctx)
	for {
		colRef, err := colIter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return fmt.Errorf("iterating collections of %s: %w", doc.Path, err)
		}

		// Iterate documents in the subcollection
		docIter := colRef.Documents(ctx)
		for {
			childSnap, err := docIter.Next()
			if err == iterator.Done {
				break
			}
			if err != nil {
				return fmt.Errorf("iterating docs in collection %s: %w", colRef.Path, err)
			}
			if err := deleteDocumentRecursive(ctx, childSnap.Ref); err != nil {
				return err
			}
		}
	}

	// Delete this document
	if _, err := doc.Delete(ctx); err != nil {
		return fmt.Errorf("delete doc %s: %w", doc.Path, err)
	}
	return nil
}
