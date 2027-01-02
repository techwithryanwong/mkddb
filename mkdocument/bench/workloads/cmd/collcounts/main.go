package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func main() {
	uri := flag.String("uri", "mongodb://127.0.0.1:27018/", "uri")
	dbName := flag.String("db", "final_cms", "db")
	out := flag.String("out", "", "out file")
	flag.Parse()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	client, err := mongo.Connect(options.Client().ApplyURI(*uri))
	if err != nil {
		panic(err)
	}
	defer client.Disconnect(ctx)
	db := client.Database(*dbName)
	names, err := db.ListCollectionNames(ctx, bson.D{})
	if err != nil {
		panic(err)
	}
	counts := map[string]int64{}
	for _, name := range names {
		var resp struct {
			Count int64 `bson:"count"`
		}
		if err := db.RunCommand(ctx, bson.D{{Key: "collStats", Value: name}}).Decode(&resp); err != nil {
			panic(fmt.Errorf("%s: %w", name, err))
		}
		counts[name] = resp.Count
	}
	data, _ := json.MarshalIndent(counts, "", "  ")
	if *out != "" {
		if err := os.WriteFile(*out, append(data, '\n'), 0o644); err != nil {
			panic(err)
		}
	}
	fmt.Println(string(data))
}
