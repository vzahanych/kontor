-- name: GetCard :one
select id, holder_name, frozen from card where id = $1;
