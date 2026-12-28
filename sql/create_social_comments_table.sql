create table if not exists stg_social_comments (
    comment_id varchar(100) primary key,
    source_platform varchar(20) not null,
    source_target_id varchar(50) not null,
    author_name varchar(150) not null,
    rating numeric(3, 1),
    comment_date date,
    cleaned_text text not null,
    char_count int not null,
    word_count int not null,
    keyword_flag boolean not null default false,
    loaded_at timestamp not null default current_timestamp
);